"""Generate a synthetic supermarket sales dataset (one row per line item).

Output: data/sales.csv  (no header, comma separated, for a Hive external table)
Columns: txn_id, txn_ts, branch, product_id, product_name, category,
         unit_price, quantity, revenue
"""
import csv, os, random
from datetime import datetime, timedelta

random.seed(51)
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "data", "sales", "sales.csv")
STOCK = os.path.join(HERE, "data", "stock", "stock.csv")
os.makedirs(os.path.dirname(STOCK), exist_ok=True)
os.makedirs(os.path.dirname(OUT), exist_ok=True)

BRANCHES = {"Malleshwaram": 1.25, "Jayanagar": 1.0, "Whitefield": 1.15, "Yelahanka": 0.7}
# product_id: (name, category, price, popularity weight, stock on hand)
PRODUCTS = {
    "P001": ("Toned Milk 1L", "Dairy", 56, 30, 600),
    "P002": ("Curd 500g", "Dairy", 40, 18, 500),
    "P003": ("Paneer 200g", "Dairy", 90, 8, 250),
    "P004": ("Sona Masoori Rice 5kg", "Staples", 420, 9, 300),
    "P005": ("Toor Dal 1kg", "Staples", 165, 10, 350),
    "P006": ("Atta 5kg", "Staples", 260, 8, 280),
    "P007": ("Sunflower Oil 1L", "Staples", 150, 9, 320),
    "P008": ("Bread Loaf", "Bakery", 45, 20, 400),
    "P009": ("Rusk 300g", "Bakery", 60, 5, 200),
    "P010": ("Bananas 1 dozen", "Produce", 60, 22, 600),
    "P011": ("Tomatoes 1kg", "Produce", 40, 21, 650),
    "P012": ("Onions 1kg", "Produce", 45, 20, 650),
    "P013": ("Potato Chips 100g", "Snacks", 30, 16, 450),
    "P014": ("Biscuits Family Pack", "Snacks", 80, 12, 380),
    "P015": ("Instant Noodles 4-pack", "Snacks", 56, 14, 420),
    "P016": ("Cola 2L", "Beverages", 95, 10, 300),
    "P017": ("Filter Coffee 500g", "Beverages", 310, 6, 150),
    "P018": ("Green Tea 100 bags", "Beverages", 240, 2, 520),
    "P019": ("Detergent 2kg", "Household", 210, 5, 220),
    "P020": ("Dishwash Liquid 500ml", "Household", 105, 6, 230),
    "P021": ("Toothpaste 150g", "Personal Care", 95, 7, 260),
    "P022": ("Shampoo 340ml", "Personal Care", 280, 3, 180),
    "P023": ("Imported Olive Oil 1L", "Staples", 899, 0.6, 210),
    "P024": ("Quinoa 500g", "Staples", 380, 0.5, 190),
}
# Hour-of-day shopping weights (8 AM – 10 PM); evening peak, weekend lift
HOUR_W = {8: 3, 9: 4, 10: 5, 11: 6, 12: 5, 13: 4, 14: 3, 15: 3, 16: 4,
          17: 7, 18: 10, 19: 11, 20: 8, 21: 4}
# Month multipliers: festival season (Oct–Nov: Dasara/Deepavali) and Dec–Jan holidays
MONTH_M = {1: 1.0, 2: 0.9, 3: 0.95, 4: 1.0, 5: 1.05, 6: 0.95, 7: 0.9,
           8: 1.05, 9: 1.1, 10: 1.35, 11: 1.4, 12: 1.2}

pids = list(PRODUCTS)
pweights = [PRODUCTS[p][3] for p in pids]
start = datetime(2025, 1, 1)
rows, txn = [], 100000
for day in range(365):
    d = start + timedelta(days=day)
    weekend = 1.3 if d.weekday() >= 5 else 1.0
    for branch, bm in BRANCHES.items():
        n_txn = int(38 * bm * weekend * MONTH_M[d.month] * random.uniform(0.85, 1.15))
        for _ in range(n_txn):
            txn += 1
            hour = random.choices(list(HOUR_W), weights=list(HOUR_W.values()))[0]
            ts = d.replace(hour=hour, minute=random.randint(0, 59), second=random.randint(0, 59))
            for pid in sorted(set(random.choices(pids, weights=pweights, k=random.randint(1, 5)))):
                name, cat, price, _, _ = PRODUCTS[pid]
                qty = random.choices([1, 2, 3, 4], weights=[60, 25, 10, 5])[0]
                rows.append([f"T{txn}", ts.strftime("%Y-%m-%d %H:%M:%S"), branch, pid,
                             name, cat, price, qty, price * qty])

with open(OUT, "w", newline="") as f:
    csv.writer(f).writerows(rows)

# Small stock dimension table for the inventory recommendation step
with open(STOCK, "w", newline="") as f:
    csv.writer(f).writerows([[p, v[4]] for p, v in PRODUCTS.items()])

print(f"Wrote {len(rows):,} line items across {txn - 100000:,} transactions to {OUT}")
