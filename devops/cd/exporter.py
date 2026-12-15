"""Export a workspace's item definitions in the same folder layout as fabric/ in this repo.

Used by the nb_git_export notebook when someone changes an item in the Fabric UI: run it,
download the zip, unzip it over fabric/ on a new branch and open a pull request.
"""
import io
import json
import re
import zipfile

from fabric_api import FabricApi

EXPORT_TYPES = {"Notebook", "DataPipeline", "VariableLibrary", "SemanticModel", "Report", "Reflex", "Lakehouse"}
SKIP = {"Notebook 1"}
EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@(?!onelake\.)[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


def platform_file(item):
    return json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": item["type"], "displayName": item["displayName"],
                     "description": item.get("description", "")},
        "config": {"version": "2.0", "logicalId": "00000000-0000-0000-0000-000000000000"}}, indent=2).encode()


def export_zip(client, workspace_id, only=None):
    """Return (zip bytes, report lines). Email addresses are replaced before anything leaves Fabric."""
    api, buf, report = FabricApi(client), io.BytesIO(), []
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for it in sorted(api.list_items(workspace_id), key=lambda i: (i["type"], i["displayName"])):
            if it["type"] not in EXPORT_TYPES or it["displayName"] in SKIP:
                continue
            if only and it["displayName"] not in only:
                continue
            try:
                parts = api.get_definition(workspace_id, it["id"])
            except Exception as e:  # some preview items have no definition API
                report.append(f"skip  {it['type']:16} {it['displayName']}: {str(e)[:100]}")
                continue
            folder = f"fabric/{it['displayName']}.{it['type']}"
            for path, data in parts.items():
                if path == ".platform":
                    continue
                if path.endswith((".json", ".py", ".tmdl", ".pbir", ".pbism")):
                    data = EMAIL.sub("redacted@example.com", data.decode("utf-8")).encode()
                z.writestr(f"{folder}/{path}", data)
            z.writestr(f"{folder}/.platform", platform_file(it))
            report.append(f"ok    {it['type']:16} {it['displayName']} ({len(parts)} parts)")
    return buf.getvalue(), report
