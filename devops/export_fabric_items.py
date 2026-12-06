"""Export Fabric item definitions from a workspace into a Git-style folder layout.

The tenant this project runs in blocks Fabric's built-in Git integration (GitHub is disabled by the
admin and Azure DevOps needs an Azure subscription), so this script does the same job by hand:
it calls the Fabric REST API `getDefinition` for every supported item and writes the parts to
`fabric/<name>.<Type>/`, the same layout Fabric's Git integration uses, plus a `.platform` file.

Usage:
    pip install azure-identity requests
    python devops/export_fabric_items.py <workspace-id> [output-folder]

You sign in once in the browser (InteractiveBrowserCredential). Re-run after changes, then commit.
"""
import base64
import json
import os
import re
import sys
import time

import requests
from azure.identity import InteractiveBrowserCredential

API = "https://api.fabric.microsoft.com/v1"
# item types that have a definition API and belong in source control
TYPES = {"Notebook", "DataPipeline", "VariableLibrary", "SemanticModel", "Report", "Reflex", "Lakehouse"}
SKIP_NAMES = {"Notebook 1"}  # scratch notebook, not part of the project

ws = sys.argv[1]
out = sys.argv[2] if len(sys.argv) > 2 else "fabric"

cred = InteractiveBrowserCredential()
token = cred.get_token("https://api.fabric.microsoft.com/.default").token
H = {"Authorization": f"Bearer {token}"}


EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@(?!onelake\.)[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
# names of people (e.g. alert recipients) to blank out before the files go to a public repo
NAMES = [n.strip() for n in os.environ.get("REDACT_NAMES", "").split(",") if n.strip()]


def redact(text):
    """Remove email addresses (keeping OneLake abfss paths) and listed personal names."""
    text = EMAIL.sub("redacted@example.com", text)
    for n in NAMES:
        text = text.replace(n, "Redacted User")
    return text


def call(method, url, **kw):
    """Call the API and follow long-running operations (202 + Location) until they finish."""
    r = requests.request(method, url, headers=H, **kw)
    if r.status_code == 202:
        loc, op = r.headers.get("Location"), r.headers.get("x-ms-operation-id")
        while True:
            time.sleep(int(r.headers.get("Retry-After", 2)))
            r = requests.get(loc, headers=H)
            state = r.json().get("status")
            if state in ("Succeeded", "Failed"):
                break
        if state == "Failed":
            raise RuntimeError(r.text)
        r = requests.get(f"{API}/operations/{op}/result", headers=H)
    r.raise_for_status()
    return r.json() if r.content else {}


items = call("GET", f"{API}/workspaces/{ws}/items")["value"]
for it in sorted(items, key=lambda i: (i["type"], i["displayName"])):
    if it["type"] not in TYPES or it["displayName"] in SKIP_NAMES:
        continue
    folder = os.path.join(out, f'{it["displayName"]}.{it["type"]}')
    try:
        parts = call("POST", f'{API}/workspaces/{ws}/items/{it["id"]}/getDefinition')["definition"]["parts"]
    except Exception as e:  # some preview item types have no definition API yet
        print(f'skip  {it["type"]:16} {it["displayName"]}: {str(e)[:120]}')
        continue
    for p in parts:
        path = os.path.join(folder, p["path"])
        os.makedirs(os.path.dirname(path), exist_ok=True)
        data = base64.b64decode(p["payload"])
        if p["path"].endswith((".json", ".py", ".tmdl", ".pbir", ".pbism")):
            data = redact(data.decode("utf-8")).encode("utf-8")
        with open(path, "wb") as f:
            f.write(data)
    if not any(p["path"] == ".platform" for p in parts):
        with open(os.path.join(folder, ".platform"), "w") as f:
            json.dump({"$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
                       "metadata": {"type": it["type"], "displayName": it["displayName"],
                                    "description": it.get("description", "")},
                       "config": {"version": "2.0", "logicalId": it["id"]}}, f, indent=2)
    print(f'ok    {it["type"]:16} {it["displayName"]} ({len(parts)} parts)')
