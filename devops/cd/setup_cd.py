# One-off setup, run from any notebook in the Dev workspace:
#   creates nb_cd_deploy, nb_git_export and the pl_cd_deploy pipeline, and schedules the pipeline hourly.
# Safe to run again: existing items are updated instead of duplicated.
import base64, json, time
import sempy.fabric as fabric

ws = fabric.get_workspace_id()
client = fabric.FabricRestClient()
REPO = "isaactony/meridian-retail-fabri"


def find(name, typ):
    items = fabric.list_items(workspace=ws)
    hit = items[(items["Display Name"] == name) & (items["Type"] == typ)]
    return hit["Id"].iloc[0] if len(hit) else None


def b64(obj):
    return base64.b64encode(json.dumps(obj).encode()).decode()


def wait(r):
    while r.status_code == 202:
        time.sleep(3)
        r = client.get(r.headers["Location"])
        if r.json().get("status") in ("Succeeded", "Failed"):
            break
    return r


def cell(src, kind="code", tags=None):
    c = {"cell_type": kind, "source": src.strip("\n").splitlines(keepends=True), "metadata": {}}
    if kind == "code":
        c.update(outputs=[], execution_count=None)
    if tags:
        c["metadata"]["tags"] = tags
    return c


def upsert_notebook(name, cells, description):
    lh = find("lh_bronze", "Lakehouse")
    nb = {"nbformat": 4, "nbformat_minor": 5, "cells": cells,
          "metadata": {"language_info": {"name": "python"},
                       "kernel_info": {"name": "synapse_pyspark"},
                       "dependencies": {"lakehouse": {"default_lakehouse": lh, "default_lakehouse_name": "lh_bronze",
                                                      "default_lakehouse_workspace_id": ws,
                                                      "known_lakehouses": [{"id": lh}]}}}}
    definition = {"format": "ipynb", "parts": [
        {"path": "notebook-content.ipynb", "payload": b64(nb), "payloadType": "InlineBase64"}]}
    nb_id = find(name, "Notebook")
    if nb_id:
        r = client.post(f"/v1/workspaces/{ws}/items/{nb_id}/updateDefinition", json={"definition": definition})
    else:
        r = client.post(f"/v1/workspaces/{ws}/items", json={"displayName": name, "type": "Notebook",
                                                            "description": description, "definition": definition})
    print(name, wait(r).status_code)


BOOT = '''
import requests, zipfile, io, sys, os, tempfile
import sempy.fabric as fabric
REPO = "%s"

def checkout(ref):
    """Download one commit of the repo and put its devops/cd folder on the import path."""
    meta = requests.get(f"https://api.github.com/repos/{REPO}/commits/{ref}",
                        headers={"Accept": "application/vnd.github+json"}, timeout=30)
    meta.raise_for_status()
    sha = meta.json()["sha"]
    archive = requests.get(f"https://codeload.github.com/{REPO}/zip/{sha}", timeout=120)
    archive.raise_for_status()
    root = tempfile.mkdtemp()
    zipfile.ZipFile(io.BytesIO(archive.content)).extractall(root)
    src = os.path.join(root, os.listdir(root)[0])
    sys.path.insert(0, os.path.join(src, "devops", "cd"))
    for m in ("fabric_api", "deployer", "exporter"):
        sys.modules.pop(m, None)
    print(f"{REPO}@{ref} = {sha[:7]}  {meta.json()['commit']['message'].splitlines()[0]}")
    return src, sha
''' % REPO

upsert_notebook("nb_cd_deploy", [
    cell("""
# CD · deploy from GitHub
Pulls one commit of `main` from GitHub and deploys it, using the code in `devops/cd/` **at that commit**.

1. Dev is updated from `fabric/` (notebooks, pipelines, variable library). Items edited in the Fabric UI since
   the last deploy are **not** overwritten. The run stops and reports drift.
2. Every decision is logged in `lh_bronze.cd_deploy_log`.
3. Changed items are promoted Dev -> Test through the `dp_meridian` deployment pipeline.
4. Production is a separate, manual run with `promote_to = "Production"`, allowed only for a commit already in Test.
""", "markdown"),
    cell("""
branch = "main"
promote_to = "Test"      # "Test" (automatic), "Production" (manual approval) or "" (Dev only)
force = False            # True overwrites items that drifted in the Fabric UI
dry_run = False          # True shows the plan without changing anything
""", tags=["parameters"]),
    cell(BOOT),
    cell("""
src, sha = checkout(branch)
import deployer
changed = deployer.run(src, sha, fabric.FabricRestClient(), spark, fabric.get_workspace_id(),
                       branch=branch, promote_to=promote_to, force=force, dry_run=dry_run)
"""),
    cell("""
display(spark.sql("SELECT logged_at, left(commit_sha, 7) AS commit, item_name, item_type, action, detail "
                  "FROM cd_deploy_log ORDER BY logged_at DESC, item_name LIMIT 40"))
"""),
], "Continuous deployment: GitHub main -> Dev -> Test")

upsert_notebook("nb_git_export", [
    cell("""
# Export Dev to Git
Use this after changing an item in the Fabric UI. It exports the item definitions in the same layout as
`fabric/` in the repo. Download the zip, unzip it over `fabric/` on a new branch and open a pull request.
""", "markdown"),
    cell('only = []   # item names to export, empty = everything', tags=["parameters"]),
    cell(BOOT),
    cell("""
import base64
src, sha = checkout("main")
import exporter
data, report = exporter.export_zip(fabric.FabricRestClient(), fabric.get_workspace_id(), only=only or None)
print("\\n".join(report))
displayHTML(f'<a download="fabric_export.zip" href="data:application/zip;base64,{base64.b64encode(data).decode()}">'
            f'Download fabric_export.zip ({len(data):,} bytes)</a>')
"""),
], "Exports Dev item definitions for a pull request")

for _ in range(30):
    if find("nb_cd_deploy", "Notebook"):
        break
    time.sleep(5)

pipeline = {"properties": {
    "description": "Hourly: deploy the latest commit on main to Dev and promote changes to Test",
    "activities": [{
        "name": "Deploy from GitHub", "type": "TridentNotebook", "dependsOn": [],
        "policy": {"timeout": "0.01:00:00", "retry": 0},
        "typeProperties": {"notebookId": find("nb_cd_deploy", "Notebook"), "workspaceId": ws,
                           "parameters": {"branch": {"value": "main", "type": "string"},
                                          "promote_to": {"value": "Test", "type": "string"}}}}]}}
definition = {"parts": [{"path": "pipeline-content.json", "payload": b64(pipeline), "payloadType": "InlineBase64"}]}
pl_id = find("pl_cd_deploy", "DataPipeline")
if pl_id:
    r = client.post(f"/v1/workspaces/{ws}/items/{pl_id}/updateDefinition", json={"definition": definition})
else:
    r = client.post(f"/v1/workspaces/{ws}/items", json={"displayName": "pl_cd_deploy", "type": "DataPipeline",
                    "description": "Continuous deployment from GitHub", "definition": definition})
print("pl_cd_deploy", wait(r).status_code)
