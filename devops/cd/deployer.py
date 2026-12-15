"""Pull-based continuous deployment from GitHub into Microsoft Fabric.

The nb_cd_deploy notebook downloads one commit of the repo and calls run(). For every
deployable item under fabric/ it decides what to do, then:

  1. updates the Dev workspace from Git (create, update or leave alone),
  2. refuses to overwrite an item someone changed in the Fabric UI since the last deploy (drift),
  3. records every decision in the cd_deploy_log Delta table,
  4. promotes the changed items Dev -> Test with the dp_meridian deployment pipeline.

Test -> Production is a separate, manual run (promote_to="Production"), and it is only
allowed for a commit that already reached Test.
"""
import hashlib
import json
import os
from datetime import datetime, timezone

from fabric_api import DEPLOYABLE_TYPES, SKIP_NAMES, FabricApi

LOG_TABLE = "cd_deploy_log"
DEPLOYMENT_PIPELINE = "dp_meridian"


# -- pure helpers (unit tested in CI) -------------------------------------------------
def normalize(data: bytes) -> bytes:
    """Ignore line endings and trailing whitespace so Git and Fabric copies compare equal."""
    text = data.decode("utf-8", errors="replace").replace("\r\n", "\n")
    return "\n".join(line.rstrip() for line in text.split("\n")).strip().encode()


def content_hash(parts: dict) -> str:
    h = hashlib.sha256()
    for path in sorted(p for p in parts if p != ".platform"):
        h.update(path.encode() + b"\0" + normalize(parts[path]) + b"\0")
    return h.hexdigest()[:16]


def read_repo_items(src_root):
    """fabric/<name>.<Type>/ folders -> list of {name, type, parts, description}."""
    items, base = [], os.path.join(src_root, "fabric")
    for folder in sorted(os.listdir(base)):
        path = os.path.join(base, folder)
        if not os.path.isdir(path) or "." not in folder:
            continue
        with open(os.path.join(path, ".platform")) as f:
            meta = json.load(f)["metadata"]
        parts = {}
        for dirpath, _, files in os.walk(path):
            for fn in files:
                full = os.path.join(dirpath, fn)
                with open(full, "rb") as f:
                    parts[os.path.relpath(full, path).replace(os.sep, "/")] = f.read()
        items.append({"name": meta["displayName"], "type": meta["type"],
                      "description": meta.get("description", ""), "parts": parts})
    return items


def decide(git_hash, ws_hash, last, force=False):
    """Return the action for one item.

    git_hash : hash of the item in this commit
    ws_hash  : hash of the item in the workspace now, or None if it does not exist
    last     : the last logged deploy of this item ({git_hash, ws_hash}) or None
    """
    if ws_hash is None:
        return "create"
    if last is None:
        # first time the pipeline sees this item: adopt it if it already matches Git
        return "baseline" if git_hash == ws_hash else ("update" if force else "drift")
    if ws_hash != last["ws_hash"] and not force:
        return "drift"          # someone edited it in Fabric after the last deploy
    if git_hash == last["git_hash"] and ws_hash == last["ws_hash"]:
        return "unchanged"
    return "update"


# -- the run -----------------------------------------------------------------------------
def _last_deploys(spark):
    if not spark.catalog.tableExists(LOG_TABLE):
        return {}
    rows = spark.sql(f"""
        SELECT item_name, item_type, git_hash, ws_hash FROM (
          SELECT *, row_number() OVER (PARTITION BY item_name, item_type ORDER BY logged_at DESC) AS rn
          FROM {LOG_TABLE} WHERE action IN ('create', 'update', 'baseline')) WHERE rn = 1""").collect()
    return {(r.item_name, r.item_type): {"git_hash": r.git_hash, "ws_hash": r.ws_hash} for r in rows}


def _last_commit(spark):
    """The commit of the last finished Dev deploy (drift runs do not count)."""
    if not spark.catalog.tableExists(LOG_TABLE):
        return None
    row = spark.sql(f"""SELECT commit_sha, MAX(logged_at) AS last_at,
                               SUM(CASE WHEN action = 'drift' THEN 1 ELSE 0 END) AS drifts
                        FROM {LOG_TABLE} WHERE item_type <> 'Stage' GROUP BY commit_sha""") \
        .where("drifts = 0").orderBy("last_at", ascending=False).first()
    return row.commit_sha if row else None


def _promoted_commits(spark, stage):
    if not spark.catalog.tableExists(LOG_TABLE):
        return set()
    rows = spark.sql(f"SELECT DISTINCT commit_sha FROM {LOG_TABLE} "
                     f"WHERE action = 'promote' AND item_name = '{stage}'").collect()
    return {r.commit_sha for r in rows}


def _log(spark, rows):
    from pyspark.sql import Row
    spark.createDataFrame([Row(**r) for r in rows]).write.mode("append").saveAsTable(LOG_TABLE)


def run(src_root, commit_sha, client, spark, workspace_id, branch="main",
        promote_to="Test", force=False, dry_run=False):
    api = FabricApi(client)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows, changed = [], []

    def log(name, item_type, action, git_hash="", ws_hash="", detail=""):
        rows.append(dict(logged_at=now, commit_sha=commit_sha, branch=branch, item_name=name,
                         item_type=item_type, action=action, git_hash=git_hash, ws_hash=ws_hash,
                         detail=detail[:500]))
        print(f"{action:10} {item_type:16} {name} {detail}")

    if promote_to == "Production":
        return _promote(api, spark, commit_sha, "Production", log, rows, dry_run)

    if not force and commit_sha == _last_commit(spark):
        print(f"Commit {commit_sha[:7]} is already deployed. Nothing to do.")
        return []

    existing = {(i["displayName"], i["type"]): i for i in api.list_items(workspace_id)}
    last = _last_deploys(spark)

    for item in read_repo_items(src_root):
        key = (item["name"], item["type"])
        if item["type"] not in DEPLOYABLE_TYPES or item["name"] in SKIP_NAMES:
            continue
        git_hash = content_hash(item["parts"])
        ws_item = existing.get(key)
        ws_hash = content_hash(api.get_definition(workspace_id, ws_item["id"])) if ws_item else None
        action = decide(git_hash, ws_hash, last.get(key), force)

        if action in ("create", "update") and not dry_run:
            if action == "create":
                api.create_item(workspace_id, item["name"], item["type"], item["parts"], item["description"])
                ws_item = {i["displayName"]: i for i in api.list_items(workspace_id)
                           if i["type"] == item["type"]}[item["name"]]
            else:
                api.update_definition(workspace_id, ws_item["id"], item["type"], item["parts"])
            # Fabric may reformat what it stores, so remember the hash it hands back
            ws_hash = content_hash(api.get_definition(workspace_id, ws_item["id"]))
            changed.append({"itemId": ws_item["id"], "itemType": item["type"], "name": item["name"]})
        detail = "changed in Fabric since the last deploy, not overwritten" if action == "drift" else ""
        log(item["name"], item["type"], action, git_hash, ws_hash or "", detail)

    drifted = [r["item_name"] for r in rows if r["action"] == "drift"]
    if not dry_run:
        _log(spark, rows) if rows else None
        rows.clear()
    if drifted:
        raise RuntimeError(f"Drift in {drifted}: export those items to Git (nb_git_export) or rerun with force=True")

    if changed and promote_to == "Test" and not dry_run:
        _promote(api, spark, commit_sha, "Test", log, rows, dry_run, only=changed)
    elif not changed:
        print("Nothing changed in Dev, so nothing to promote.")
    return changed


def _promote(api, spark, commit_sha, target, log, rows, dry_run, only=None):
    """Deploy Dev -> Test (only the changed items) or Test -> Production (gated)."""
    pipeline = api.find_deployment_pipeline(DEPLOYMENT_PIPELINE)
    stages = api.stages(pipeline["id"])               # Development, Test, Production
    src, dst = (stages[0], stages[1]) if target == "Test" else (stages[1], stages[2])

    if target == "Production" and commit_sha not in _promoted_commits(spark, "Test"):
        raise RuntimeError(f"Commit {commit_sha[:7]} has not been promoted to Test yet. Test first, then Production.")

    stage_items = api.stage_items(pipeline["id"], src["id"])
    if only is not None:
        by_name = {(i["itemDisplayName"], i["itemType"]): i for i in stage_items}
        items = [by_name[(c["name"], c["itemType"])] for c in only if (c["name"], c["itemType"]) in by_name]
    else:
        items = [i for i in stage_items if i["itemType"] in DEPLOYABLE_TYPES
                 and i["itemDisplayName"] not in SKIP_NAMES]
    names = ", ".join(sorted(i["itemDisplayName"] for i in items))
    if dry_run:
        print(f"[dry run] would promote to {target}: {names}")
        return items
    try:
        api.deploy_stage(pipeline["id"], src["id"], dst["id"], items,
                         note=f"CD from Git commit {commit_sha[:7]}: {names}")
        log(target, "Stage", "promote", detail=names)
    except Exception as e:
        # The notebook's own token is not allowed to call the deployment pipelines deploy API
        # (403 InsufficientScopes). Record it and leave the click in dp_meridian to a person.
        if "InsufficientScopes" not in str(e):
            raise
        log(target, "Stage", "promote_pending", detail=f"deploy in dp_meridian: {names}")
        print(f"Promotion to {target} needs a person: open dp_meridian and deploy {names}.")
    _log(spark, rows)
    rows.clear()
    return items
