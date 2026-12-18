# Creates or updates the rtd_fleet Real-Time Dashboard over eh_fleet.
# Run from any notebook in the Dev workspace after setup_rti.py.
import base64, json, uuid
import sempy.fabric as fabric

ws = fabric.get_workspace_id()
client = fabric.FabricRestClient()
items = fabric.list_items(workspace=ws)
db_id = items[(items["Display Name"] == "eh_fleet") & (items["Type"] == "KQLDatabase")]["Id"].iloc[0]
query_uri = client.get(f"/v1/workspaces/{ws}/kqlDatabases/{db_id}").json()["properties"]["queryServiceUri"]

ds_id, page_id = str(uuid.uuid4()), str(uuid.uuid4())
TILES = [
    # title, visual, x, y, w, h, query, visual options
    ("Trucks on the road", "card", 0, 0, 4, 4,
     "LatestPositions() | where event_time > ago(5m) | count", {}),
    ("Stopped 30+ minutes", "card", 4, 0, 4, 4,
     "StoppedTrucks() | count", {}),
    ("Engines over 105 C", "card", 8, 0, 4, 4,
     "HotEngines() | count", {}),
    ("Events per minute", "line", 12, 0, 12, 8,
     "TruckEvents | where event_time > ago(1h) | summarize events = count() by bin(event_time, 1m)", {}),
    ("Where the fleet is now", "map", 0, 4, 12, 12,
     "LatestPositions() | project truck_id, lon, lat, status, speed_kmh",
     {"map__type": "bubble", "map__latitudeColumn": "lat", "map__longitudeColumn": "lon",
      "map__labelColumn": "truck_id", "map__sizeColumn": None, "map__sizeDisabled": True,
      "map__geoType": "numeric", "map__geoPointColumn": None}),
    ("Speed by truck", "line", 12, 8, 12, 8,
     "TruckEvents | where event_time > ago(1h) | summarize speed = avg(speed_kmh) by truck_id, bin(event_time, 2m)", {}),
    ("Stopped trucks", "table", 0, 16, 12, 7,
     "StoppedTrucks() | project truck_id, driver, route, stopped_since, stopped_min", {}),
    ("Engine temperature", "line", 12, 16, 12, 7,
     "TruckEvents | where event_time > ago(1h) | summarize temp = max(engine_temp_c) by truck_id, bin(event_time, 2m)", {}),
]

queries, tiles = [], []
for title, visual, x, y, w, h, text, options in TILES:
    qid = str(uuid.uuid4())
    queries.append({"id": qid, "dataSource": {"kind": "inline", "dataSourceId": ds_id}, "text": text,
                    "usedVariables": []})
    tiles.append({"id": str(uuid.uuid4()), "title": title, "visualType": visual, "pageId": page_id,
                  "layout": {"x": x, "y": y, "width": w, "height": h},
                  "queryRef": {"kind": "query", "queryId": qid}, "visualOptions": options})

dashboard = {
    "$schema": "https://dataexplorer.azure.com/static/d/schema/60/dashboard.json",
    "schema_version": "60",
    "title": "rtd_fleet",
    "autoRefresh": {"enabled": True, "defaultInterval": "30s", "minInterval": "30s"},
    "baseQueries": [], "parameters": [], "tiles": tiles, "queries": queries,
    "dataSources": [{"id": ds_id, "name": "eh_fleet", "clusterUri": query_uri, "database": db_id, "workspace": ws,
                     "kind": "kusto-trident", "scopeId": "kusto-trident"}],
    "pages": [{"id": page_id, "name": "Fleet"}],
}
definition = {"parts": [{"path": "RealTimeDashboard.json",
                         "payload": base64.b64encode(json.dumps(dashboard).encode()).decode(),
                         "payloadType": "InlineBase64"}]}
hit = items[(items["Display Name"] == "rtd_fleet") & (items["Type"] == "KQLDashboard")]
if len(hit):
    r = client.post(f"/v1/workspaces/{ws}/kqlDashboards/{hit['Id'].iloc[0]}/updateDefinition",
                    json={"definition": definition})
else:
    r = client.post(f"/v1/workspaces/{ws}/kqlDashboards",
                    json={"displayName": "rtd_fleet", "description": "Live fleet tracking", "definition": definition})
print("rtd_fleet", r.status_code, r.text[:500])
