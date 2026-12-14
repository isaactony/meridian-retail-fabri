# Creates the incremental notebooks (11-14) and the pl_meridian_incremental pipeline with the Fabric REST API.
# Run it from a Fabric notebook in the Dev workspace. The notebooks are read from the GitHub repo.
import base64, json, time, requests
import sempy.fabric as fabric

REPO = "https://raw.githubusercontent.com/isaactony/meridian-retail-fabri/main"
LAKEHOUSE = {"11_bronze_incremental": "lh_bronze", "12_silver_merge": "lh_silver",
             "13_gold_scd2": "lh_gold", "14_model_surrogate_keys": "lh_gold"}

ws = fabric.get_workspace_id()
client = fabric.FabricRestClient()

def find(name, typ):
    items = fabric.list_items(workspace=ws)
    hit = items[(items["Display Name"] == name) & (items["Type"] == typ)]
    return hit["Id"].iloc[0] if len(hit) else None

def b64(obj):
    return base64.b64encode(json.dumps(obj).encode()).decode()

for name, lakehouse in LAKEHOUSE.items():
    nb = requests.get(f"{REPO}/notebooks/{name}.ipynb?v={time.time()}").json()   # ?v= skips the CDN cache
    lh = find(lakehouse, "Lakehouse")
    nb["metadata"]["dependencies"] = {"lakehouse": {
        "default_lakehouse": lh, "default_lakehouse_name": lakehouse,
        "default_lakehouse_workspace_id": ws, "known_lakehouses": [{"id": lh}]}}
    definition = {"format": "ipynb", "parts": [
        {"path": "notebook-content.ipynb", "payload": b64(nb), "payloadType": "InlineBase64"}]}
    nb_id = find(name, "Notebook")
    if nb_id:
        r = client.post(f"/v1/workspaces/{ws}/items/{nb_id}/updateDefinition", json={"definition": definition})
    else:
        r = client.post(f"/v1/workspaces/{ws}/items", json={"displayName": name, "type": "Notebook", "definition": definition})
    print(name, r.status_code)

for _ in range(30):   # creation is asynchronous, wait until all four notebooks exist
    if all(find(n, "Notebook") for n in LAKEHOUSE):
        break
    time.sleep(5)

def activity(name, nb, after=None):
    return {"name": name, "type": "TridentNotebook",
            "dependsOn": [{"activity": after, "dependencyConditions": ["Succeeded"]}] if after else [],
            "policy": {"timeout": "0.01:00:00", "retry": 1, "retryIntervalInSeconds": 120},
            "typeProperties": {"notebookId": find(nb, "Notebook"), "workspaceId": ws}}

pipeline = {"properties": {
    "description": "Daily incremental refresh: new folders only, MERGE into silver, SCD Type 2 in gold",
    "activities": [activity("Bronze incremental", "11_bronze_incremental"),
                   activity("Silver merge", "12_silver_merge", "Bronze incremental"),
                   activity("Gold SCD2", "13_gold_scd2", "Silver merge")]}}
definition = {"parts": [{"path": "pipeline-content.json", "payload": b64(pipeline), "payloadType": "InlineBase64"}]}
pl_id = find("pl_meridian_incremental", "DataPipeline")
if pl_id:
    r = client.post(f"/v1/workspaces/{ws}/items/{pl_id}/updateDefinition", json={"definition": definition})
else:
    r = client.post(f"/v1/workspaces/{ws}/items", json={"displayName": "pl_meridian_incremental",
                    "type": "DataPipeline", "definition": definition})
print("pl_meridian_incremental", r.status_code)
