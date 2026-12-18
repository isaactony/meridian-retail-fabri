# nb_fleet_simulator: streams fake delivery-truck telemetry into the es_fleet Eventstream.
#
# It first replays the last hour (so dashboards and alerts have history right away),
# then streams live readings every few seconds for RUN_MINUTES.
# Two trucks misbehave on purpose:
#   T07 pulls into a lay-by 45 minutes ago and never moves again (the "stopped" alert)
#   T03's engine temperature creeps past 105 C (the "hot engine" tile)
# The Eventstream connection is looked up at run time through the Fabric API, so no key
# is ever written into code or settings.

# parameters
RUN_MINUTES = 20
LIVE_INTERVAL_SECONDS = 5
BACKFILL_MINUTES = 60
EVENTSTREAM_NAME = "es_fleet"

import json, math, random, time
from datetime import datetime, timedelta, timezone

import sempy.fabric as fabric
from azure.eventhub import EventData, EventHubProducerClient

DEPOT = ("Leeds DC", 53.7997, -1.5492)
STOPS = {
    "Manchester": (53.4808, -2.2426), "Sheffield": (53.3811, -1.4701), "York": (53.9590, -1.0815),
    "Bradford": (53.7950, -1.7594), "Hull": (53.7676, -0.3274), "Harrogate": (53.9921, -1.5418),
    "Wakefield": (53.6833, -1.4977), "Huddersfield": (53.6458, -1.7850),
}
DRIVERS = ["Amara Okafor", "Ben Hughes", "Chloe Patel", "Dan Whitaker", "Ella Novak",
           "Femi Adeyemi", "Grace Lin", "Harry Doyle"]
TRUCKS = [{"truck_id": f"T{i + 1:02d}", "driver": d, "dest": s, "fuel": random.uniform(60, 95),
           "phase": random.random()} for i, (d, s) in enumerate(zip(DRIVERS, STOPS))]


def reading(truck, t, start):
    """Position and sensors of one truck at time t. Deterministic per truck, plus a little noise."""
    lat0, lon0 = DEPOT[1], DEPOT[2]
    lat1, lon1 = STOPS[truck["dest"]]
    minutes = (t - start).total_seconds() / 60
    # each truck shuttles depot -> stop -> depot on a 90 minute loop
    frac = ((minutes / 90) + truck["phase"]) % 1
    leg = frac * 2 if frac < 0.5 else (1 - frac) * 2
    speed = random.uniform(55, 88)
    status = "moving"
    if 0.47 < frac < 0.53:
        speed, status = 0.0, "delivering"
    if truck["truck_id"] == "T07" and t >= start + timedelta(minutes=15):
        # broke down in a lay-by and stays there
        frozen = start + timedelta(minutes=15)
        f = ((frozen - start).total_seconds() / 60 / 90 + truck["phase"]) % 1
        leg = f * 2 if f < 0.5 else (1 - f) * 2
        speed, status = 0.0, "stopped"
    temp = 88 + speed / 12 + random.uniform(-1.5, 1.5)
    if truck["truck_id"] == "T03":
        temp += max(0.0, minutes - 40) * 0.6
    truck["fuel"] = max(5.0, truck["fuel"] - speed / 9000)
    return {
        "event_time": t.isoformat(), "truck_id": truck["truck_id"], "driver": truck["driver"],
        "route": f"{DEPOT[0]} - {truck['dest']}",
        "lat": round(lat0 + (lat1 - lat0) * leg + random.uniform(-0.0004, 0.0004), 6),
        "lon": round(lon0 + (lon1 - lon0) * leg + random.uniform(-0.0004, 0.0004), 6),
        "speed_kmh": round(speed, 1), "engine_temp_c": round(temp, 1),
        "fuel_pct": round(truck["fuel"], 1), "status": status,
    }


def connection_string():
    ws = fabric.get_workspace_id()
    client = fabric.FabricRestClient()
    items = fabric.list_items(workspace=ws)
    es_id = items[(items["Display Name"] == EVENTSTREAM_NAME) & (items["Type"] == "Eventstream")]["Id"].iloc[0]
    topo = client.get(f"/v1/workspaces/{ws}/eventstreams/{es_id}/topology").json()
    src = next(s for s in topo["sources"] if s["type"] == "CustomEndpoint")
    conn = client.get(f"/v1/workspaces/{ws}/eventstreams/{es_id}/sources/{src['id']}/connection").json()
    return conn["accessKeys"]["primaryConnectionString"], conn["eventHubName"]


def send(producer, events):
    batch = producer.create_batch()
    for e in events:
        try:
            batch.add(EventData(json.dumps(e)))
        except ValueError:
            producer.send_batch(batch)
            batch = producer.create_batch()
            batch.add(EventData(json.dumps(e)))
    producer.send_batch(batch)


conn_str, hub = connection_string()
producer = EventHubProducerClient.from_connection_string(conn_str, eventhub_name=hub)
now = datetime.now(timezone.utc)
start = now - timedelta(minutes=BACKFILL_MINUTES)

with producer:
    history, t = [], start
    while t < now:
        history += [reading(tr, t, start) for tr in TRUCKS]
        t += timedelta(seconds=30)
    send(producer, history)
    print(f"Replayed {len(history)} events covering the last {BACKFILL_MINUTES} minutes")

    sent, end = 0, time.time() + RUN_MINUTES * 60
    while time.time() < end:
        t = datetime.now(timezone.utc)
        send(producer, [reading(tr, t, start) for tr in TRUCKS])
        sent += len(TRUCKS)
        time.sleep(LIVE_INTERVAL_SECONDS)
    print(f"Streamed {sent} live events over {RUN_MINUTES} minutes")
