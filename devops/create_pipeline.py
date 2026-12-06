# Creates the pl_meridian_daily orchestration pipeline with the Fabric REST API.
import base64, json
import sempy.fabric as fabric

ws = fabric.get_workspace_id()
items = fabric.list_items(workspace=ws)
nb_id = lambda name: items[(items["Display Name"] == name) & (items["Type"] == "Notebook")]["Id"].iloc[0]

def notebook(name, nb, after=None):
    return {
        "name": name, "type": "TridentNotebook",
        "dependsOn": [{"activity": after, "dependencyConditions": ["Succeeded"]}] if after else [],
        "policy": {"timeout": "0.02:00:00", "retry": 1, "retryIntervalInSeconds": 120},
        "typeProperties": {"notebookId": nb_id(nb), "workspaceId": ws,
                           # allow %pip install inside pipeline runs (needed by 04 for semantic-link-labs)
                           "parameters": {"_inlineInstallationEnabled": {"value": True, "type": "bool"}}},
    }

pipeline = {"properties": {
    "description": "Daily Meridian Retail refresh: bronze -> silver -> gold -> semantic model",
    "activities": [
        notebook("Bronze ingest", "01_bronze_ingest"),
        notebook("Silver clean", "02_silver_clean", "Bronze ingest"),
        notebook("Gold star schema", "03_gold_star_schema", "Silver clean"),
        notebook("Semantic model", "04_semantic_model", "Gold star schema"),
    ]}}

payload = base64.b64encode(json.dumps(pipeline).encode()).decode()
client = fabric.FabricRestClient()
r = client.post(f"/v1/workspaces/{ws}/items", json={
    "displayName": "pl_meridian_daily", "type": "DataPipeline",
    "description": "Orchestrates the Meridian medallion notebooks",
    "definition": {"parts": [{"path": "pipeline-content.json", "payload": payload, "payloadType": "InlineBase64"}]}})
print(r.status_code, r.text[:500])
