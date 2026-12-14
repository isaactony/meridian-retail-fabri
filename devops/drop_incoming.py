# Drops daily source folders into lh_bronze/Files/incoming, the way a source system would.
# Run it from a Fabric notebook. Pick the days to drop in DAYS.
import requests
import sempy.fabric as fabric

DAYS = globals().get("DROP_DAYS") or ["2026-01-01"]   # set DROP_DAYS before running to pick other days
REPO = "https://raw.githubusercontent.com/isaactony/meridian-retail-fabri/main/data/incoming"
FILES = ["customers.csv", "products.csv", "orders.csv", "order_lines.csv"]

ws = fabric.get_workspace_id()
items = fabric.list_items(workspace=ws)
lh = items[(items["Display Name"] == "lh_bronze") & (items["Type"] == "Lakehouse")]["Id"].iloc[0]
base = f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Files/incoming"

for day in DAYS:
    for file in FILES:
        r = requests.get(f"{REPO}/{day}/{file}")
        if r.status_code == 404:
            continue                      # not every file arrives every day
        notebookutils.fs.put(f"{base}/{day}/{file}", r.text, True)
        print("dropped", f"{day}/{file}")
