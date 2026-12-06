"""
Generate a realistic (fictional) business dataset for a retail medallion project.

Company: Meridian Retail Co. — a multi-channel retailer (physical stores + online)
selling electronics, home, office and lifestyle products across 2023-2025.

Raw files are intentionally "dirty" (as source systems usually are) so the
Bronze -> Silver step has real cleaning work to do:
  - duplicate customer rows, mixed-case / blank emails, inconsistent region names
  - order dates in mixed formats, a few orders pointing at unknown customers
  - product prices stored as text with currency symbols, missing categories
  - negative / zero quantities, null discounts, duplicate order lines

Standard library only. Run:  python3 generate_data.py
Output: data/raw/*.csv
"""
import csv
import os
import random
from datetime import date, timedelta

random.seed(42)
OUT = "/lakehouse/default/Files/raw"  # lh_bronze must be the default lakehouse
os.makedirs(OUT, exist_ok=True)

START, END = date(2023, 1, 1), date(2025, 12, 31)

FIRST = ["James", "Mary", "John", "Linda", "David", "Sarah", "Michael", "Emma", "Daniel", "Olivia",
         "Thabo", "Aisha", "Wei", "Priya", "Carlos", "Fatima", "Kwame", "Sofia", "Liam", "Zanele",
         "Noah", "Amara", "Ethan", "Chloe", "Lucas", "Grace", "Ahmed", "Mia", "Samuel", "Nia"]
LAST = ["Smith", "Johnson", "Brown", "Williams", "Jones", "Garcia", "Miller", "Davis", "Nkosi",
        "Patel", "Chen", "Okafor", "Martinez", "Wilson", "Anderson", "Taylor", "Thomas", "Moore",
        "Mensah", "Dlamini", "Khan", "Lee", "Walker", "Hall", "Young", "King", "Wright", "Lopez"]

# region -> cities; plus "dirty" spelling variants that appear in source data
REGIONS = {
    "North": ["Leeds", "Manchester", "Newcastle", "York"],
    "South": ["Brighton", "Southampton", "Portsmouth", "Plymouth"],
    "East": ["Norwich", "Cambridge", "Ipswich", "Colchester"],
    "West": ["Bristol", "Bath", "Exeter", "Gloucester"],
    "Central": ["Birmingham", "Nottingham", "Leicester", "Coventry"],
}
REGION_VARIANTS = {
    "North": ["North", "north", "NORTH", "N."],
    "South": ["South", "south", "Sth"],
    "East": ["East", "east", "E."],
    "West": ["West", "west", "WEST"],
    "Central": ["Central", "central", "Centre", "Midlands"],
}
SEGMENTS = [("Consumer", 0.70), ("Small Business", 0.20), ("Corporate", 0.10)]

CATALOG = {
    "Electronics": {
        "Laptops": (450, 1800), "Smartphones": (200, 1200), "Headphones": (25, 350),
        "Monitors": (120, 700), "Accessories": (8, 90)},
    "Home & Kitchen": {
        "Small Appliances": (30, 400), "Cookware": (15, 220), "Furniture": (80, 1200),
        "Decor": (10, 150)},
    "Office Supplies": {
        "Paper & Notebooks": (3, 40), "Desk Accessories": (5, 80), "Printers & Ink": (20, 450),
        "Office Chairs": (90, 650)},
    "Sports & Outdoors": {
        "Fitness Equipment": (20, 900), "Camping": (15, 400), "Cycling": (25, 1500)},
    "Health & Beauty": {
        "Skincare": (6, 90), "Personal Care Devices": (20, 250), "Supplements": (8, 60)},
}
BRANDS = ["Apex", "Northfield", "Lumora", "Vantage", "Kestrel", "Orbit", "Halden", "Brightway",
          "Solace", "Ironbark", "Novapeak", "Cobalt"]
PAYMENT = [("Card", 0.62), ("Digital Wallet", 0.20), ("Cash", 0.10), ("Bank Transfer", 0.05),
           ("Buy Now Pay Later", 0.03)]
RETURN_REASONS = ["Damaged on arrival", "Wrong item sent", "Changed mind", "Not as described",
                  "Defective", "Arrived late", "Better price elsewhere"]


def wchoice(pairs):
    r, acc = random.random(), 0.0
    for v, w in pairs:
        acc += w
        if r <= acc:
            return v
    return pairs[-1][0]


def rand_date(a, b):
    return a + timedelta(days=random.randint(0, (b - a).days))


def messy_date(d):
    """Source systems export dates in different formats."""
    fmt = random.choices(["%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%b-%Y"], [0.80, 0.10, 0.05, 0.05])[0]
    return d.strftime(fmt)


def write(name, header, rows):
    path = os.path.join(OUT, name)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"  {name:<22} {len(rows):>8,} rows")


# ---------------------------------------------------------------- stores
stores = []
sid = 1
for region, cities in REGIONS.items():
    for city in cities:
        if random.random() < 0.75:
            stores.append([f"ST{sid:03d}", f"Meridian {city}", "Store", city, region,
                           rand_date(date(2015, 1, 1), date(2022, 6, 30)).isoformat(),
                           random.randint(450, 2500)])
            sid += 1
stores.append([f"ST{sid:03d}", "Meridian Online", "Online", "Online", "National",
               date(2018, 3, 1).isoformat(), ""])
ONLINE_STORE = f"ST{sid:03d}"
physical = [s for s in stores if s[2] == "Store"]

# ---------------------------------------------------------------- products
products = []
pid = 1
for cat, subs in CATALOG.items():
    for sub, (lo, hi) in subs.items():
        for _ in range(random.randint(10, 22)):
            price = round(random.uniform(lo, hi), 2)
            cost = round(price * random.uniform(0.45, 0.75), 2)
            brand = random.choice(BRANDS)
            name = f"{brand} {sub.rstrip('s')} {random.choice(['Pro', 'Lite', 'Max', 'Plus', 'Classic', 'Go', 'X', 'Air', 'Prime'])} {random.randint(100, 999)}"
            # dirty: price sometimes stored as text with symbol/thousands separator
            price_txt = random.choices([f"{price:.2f}", f"£{price:,.2f}", f" {price} "], [0.85, 0.10, 0.05])[0]
            products.append([f"P{pid:04d}", name, cat if random.random() > 0.02 else "", sub, brand,
                             f"{cost:.2f}", price_txt,
                             rand_date(date(2020, 1, 1), date(2025, 6, 30)).isoformat()])
            pid += 1
PRICE = {p[0]: float(p[6].replace("£", "").replace(",", "").strip()) for p in products}
# popularity weights: cheaper items sell more often
POP = [1 / (PRICE[p[0]] ** 0.45) for p in products]

# ---------------------------------------------------------------- customers
customers = []
for cid in range(1, 6001):
    fn, ln = random.choice(FIRST), random.choice(LAST)
    region = random.choice(list(REGIONS))
    city = random.choice(REGIONS[region])
    email = f"{fn}.{ln}{random.randint(1, 999)}@example.com"
    email = random.choices([email.lower(), email, email.upper(), ""], [0.80, 0.10, 0.05, 0.05])[0]
    customers.append([f"C{cid:05d}", fn, ln, email,
                      f"07{random.randint(100, 999)} {random.randint(100000, 999999)}" if random.random() > 0.15 else "",
                      city, random.choice(REGION_VARIANTS[region]), wchoice(SEGMENTS),
                      messy_date(rand_date(date(2019, 1, 1), date(2025, 10, 31))),
                      random.choices(["Y", "N", "yes", "no", ""], [0.45, 0.40, 0.05, 0.05, 0.05])[0]])
# dirty: ~2% exact/near duplicate customer rows (CRM double-entry)
for c in random.sample(customers, 120):
    dup = c.copy()
    dup[3] = dup[3].upper()
    customers.append(dup)
random.shuffle(customers)
CUST_IDS = sorted({c[0] for c in customers})
CUST_REGION = {}
for c in customers:
    for r, v in REGION_VARIANTS.items():
        if c[6] in v:
            CUST_REGION[c[0]] = r

# ---------------------------------------------------------------- orders, lines, returns
def daily_volume(d):
    """Seasonality + growth: Black Friday/Christmas peaks, quieter Jan/Feb, weekends busier."""
    base = 32 * (1 + 0.18 * ((d - START).days / 365))  # ~18% yearly growth
    month_factor = {1: 0.75, 2: 0.78, 3: 0.92, 4: 0.95, 5: 1.0, 6: 1.02, 7: 1.05, 8: 1.08,
                    9: 0.97, 10: 1.0, 11: 1.45, 12: 1.65}[d.month]
    wk = 1.25 if d.weekday() >= 5 else 1.0
    bf = 2.6 if (d.month == 11 and 22 <= d.day <= 29) else 1.0
    return max(1, int(random.gauss(base * month_factor * wk * bf, 4)))


orders_by_year = {2023: [], 2024: [], 2025: []}
lines, returns = [], []
oid = 100000
d = START
while d <= END:
    for _ in range(daily_volume(d)):
        oid += 1
        cust = random.choice(CUST_IDS) if random.random() > 0.004 else f"C{random.randint(90000, 99999)}"  # dirty: orphan
        online_share = 0.30 + 0.10 * ((d - START).days / 1095)  # online grows 30% -> 40%
        if random.random() < online_share:
            store, channel = ONLINE_STORE, "Online"
            ship = round(random.choice([0, 0, 3.99, 4.99, 6.99]), 2)
        else:
            reg = CUST_REGION.get(cust)
            local = [s for s in physical if s[4] == reg] or physical
            store, channel = random.choice(local)[0], "Store"
            ship = 0
        status = random.choices(["Completed", "Cancelled", "Returned"], [0.91, 0.04, 0.05])[0]
        orders_by_year[d.year].append([f"SO{oid}", messy_date(d), cust, store,
                                       channel if random.random() > 0.01 else channel.upper(),
                                       wchoice(PAYMENT), status, f"{ship:.2f}"])
        n_lines = random.choices([1, 2, 3, 4, 5], [0.45, 0.28, 0.15, 0.08, 0.04])[0]
        chosen = random.choices(products, weights=POP, k=n_lines)
        for ln_no, p in enumerate(chosen, 1):
            qty = random.choices([1, 2, 3, 4, 5, 10], [0.62, 0.20, 0.08, 0.05, 0.03, 0.02])[0]
            if random.random() < 0.003:
                qty = random.choice([0, -1])  # dirty: bad quantity
            disc = random.choices([0, 0.05, 0.10, 0.15, 0.20, 0.30], [0.60, 0.12, 0.12, 0.07, 0.06, 0.03])[0]
            if d.month == 11 and 22 <= d.day <= 29:
                disc = max(disc, random.choice([0.20, 0.25, 0.30, 0.40]))
            unit = PRICE[p[0]]
            row = [f"SO{oid}", ln_no, p[0], qty, f"{unit:.2f}", "" if random.random() < 0.01 else f"{disc:.2f}"]
            lines.append(row)
            if random.random() < 0.002:
                lines.append(row.copy())  # dirty: duplicated line from system retry
            if status == "Returned" and random.random() < 0.8:
                rd = d + timedelta(days=random.randint(2, 30))
                returns.append([f"RT{len(returns) + 1:06d}", f"SO{oid}", p[0], rd.isoformat(),
                                random.choice(RETURN_REASONS), max(1, qty),
                                f"{unit * max(1, qty) * (1 - disc):.2f}"])
    d += timedelta(days=1)

# ---------------------------------------------------------------- monthly targets
targets = []
for s in stores:
    scale = 4.5 if s[2] == "Online" else random.uniform(0.6, 1.4)
    for y in (2023, 2024, 2025):
        for m in range(1, 13):
            seas = {11: 1.4, 12: 1.6, 1: 0.8, 2: 0.8}.get(m, 1.0)
            targets.append([s[0], f"{y}-{m:02d}", round(9000 * scale * seas * (1.15 ** (y - 2023)), -2)])

print(f"Writing to {OUT}")
write("stores.csv", ["store_id", "store_name", "channel", "city", "region", "open_date", "floor_area_sqm"], stores)
write("products.csv", ["product_id", "product_name", "category", "subcategory", "brand", "unit_cost", "list_price", "launch_date"], products)
write("customers.csv", ["customer_id", "first_name", "last_name", "email", "phone", "city", "region", "segment", "signup_date", "marketing_opt_in"], customers)
for y, rows in orders_by_year.items():
    write(f"orders_{y}.csv", ["order_id", "order_date", "customer_id", "store_id", "channel", "payment_method", "order_status", "shipping_fee"], rows)
write("order_lines.csv", ["order_id", "line_number", "product_id", "quantity", "unit_price", "discount_pct"], lines)
write("returns.csv", ["return_id", "order_id", "product_id", "return_date", "return_reason", "quantity_returned", "refund_amount"], returns)
write("sales_targets.csv", ["store_id", "month", "target_amount"], targets)
