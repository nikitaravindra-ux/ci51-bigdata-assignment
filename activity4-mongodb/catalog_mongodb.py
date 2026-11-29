"""Activity 4 - E-commerce product catalog in MongoDB, compared with a relational design.

Task 1  Design a flexible document schema (category-specific attributes, embedded
        variants, embedded rating summary + recent reviews, per-warehouse stock).
Task 2  Insert, search, update and delete operations (CRUD) + aggregation + indexes.
Task 3  Compare with the same catalog normalised into relational tables (SQLite):
        schema, query shape and measured query time.

Usage: python catalog_mongodb.py      (needs mongod on localhost:27017)
"""
import os, random, time, json
import psycopg2
from psycopg2.extras import execute_values
from pymongo import MongoClient, ASCENDING, DESCENDING, TEXT

random.seed(4)
HERE = os.path.dirname(os.path.abspath(__file__))
os.makedirs(os.path.join(HERE, "outputs"), exist_ok=True)
OUT = open(os.path.join(HERE, "outputs", "mongodb_results.txt"), "w")
def log(s=""):
    print(s); OUT.write(str(s) + "\n")
def show(title, docs):
    log(f"\n> {title}")
    for d in docs:
        log("  " + json.dumps(d, default=str))

client = MongoClient("mongodb://localhost:27017")
db = client["shopkart"]
db.products.drop()

# ------------------------------------------------------------------ Task 1: data
BRANDS = {"Electronics": ["Boat", "Noise", "Samsung", "OnePlus", "Sony"],
          "Fashion": ["Allen Solly", "FabIndia", "Levi's", "W", "Puma"],
          "Books": ["Penguin", "HarperCollins", "Rupa", "Westland"],
          "Home": ["Prestige", "Milton", "Pigeon", "Cello"]}
WAREHOUSES = ["BLR-1", "BLR-2", "MUM-1"]
ALL_RATINGS = {}          # full review history, used for the relational version

def make_product(i):
    cat = random.choice(list(BRANDS))
    brand = random.choice(BRANDS[cat])
    n_reviews = random.randint(0, 40)
    ratings = [random.choices([1, 2, 3, 4, 5], weights=[1, 1, 3, 6, 6])[0] for _ in range(n_reviews)]
    ALL_RATINGS[f"SKU{i:06d}"] = ratings
    doc = {
        "sku": f"SKU{i:06d}", "category": cat, "brand": brand, "price": 0,
        "stock": {w: random.randint(0, 60) for w in WAREHOUSES},
        "rating": {"avg": round(sum(ratings) / n_reviews, 2) if n_reviews else None, "count": n_reviews},
        "reviews": [{"user": f"user{random.randint(1, 5000)}", "stars": r} for r in ratings[-3:]],
        "tags": [],
    }
    if cat == "Electronics":                      # category-specific fields: no schema change needed
        kind = random.choice(["Earbuds", "Smartwatch", "Phone"])
        doc.update(name=f"{brand} {kind} {random.randint(100, 999)}", price=random.randint(999, 49999),
                   specs={"battery_hrs": random.choice([20, 30, 40, 50]),
                          "bluetooth": random.choice(["5.0", "5.3"]),
                          "warranty_months": random.choice([6, 12, 24])},
                   tags=[kind.lower(), "wireless"])
    elif cat == "Fashion":
        kind = random.choice(["Kurta", "Jeans", "Shirt", "Sneakers"])
        doc.update(name=f"{brand} {kind}", price=random.randint(499, 4999),
                   variants=[{"size": s, "color": c, "qty": random.randint(0, 15)}
                             for s in random.sample(["S", "M", "L", "XL"], 3)
                             for c in random.sample(["black", "blue", "white", "maroon"], 2)],
                   material=random.choice(["cotton", "linen", "denim", "polyester"]),
                   tags=[kind.lower()])
    elif cat == "Books":
        doc.update(name=f"Book Title {i}", price=random.randint(199, 899),
                   author=f"Author {random.randint(1, 400)}", isbn=f"978{random.randint(10**9, 10**10 - 1)}",
                   pages=random.randint(120, 700), book_language=random.choice(["English", "Kannada", "Hindi"]),
                   tags=["book"])
    else:
        kind = random.choice(["Pressure Cooker", "Water Bottle", "Mixer Grinder", "Lunch Box"])
        doc.update(name=f"{brand} {kind}", price=random.randint(199, 6999),
                   dimensions_cm={"h": random.randint(10, 40), "w": random.randint(10, 40)},
                   tags=[kind.lower(), "kitchen"])
    return doc

N = 20000
docs = [make_product(i) for i in range(1, N + 1)]
log("=== Task 1: document schema ===")
show("Sample Electronics document", [{k: v for k, v in docs[[d['category'] for d in docs].index('Electronics')].items() if k != '_id'}])
show("Sample Fashion document (embedded variants)", [{k: v for k, v in docs[[d['category'] for d in docs].index('Fashion')].items() if k != '_id'}])

# ------------------------------------------------------------------ Task 2: CRUD
log("\n=== Task 2: CRUD operations ===")
t = time.time(); res = db.products.insert_many(docs)
log(f"\ninsert_many: {len(res.inserted_ids)} documents in {time.time() - t:.2f} s")
db.products.insert_one({"sku": "SKU999999", "name": "Noise Smart Ring", "category": "Electronics",
                        "brand": "Noise", "price": 12999, "stock": {"BLR-1": 5},
                        "rating": {"avg": None, "count": 0}, "reviews": [],
                        "specs": {"battery_hrs": 120, "sensors": ["SpO2", "HR", "temp"]},
                        "tags": ["ring", "wearable"]})
log("insert_one: Noise Smart Ring (new field 'sensors' - no ALTER TABLE needed)")

# Search 1: filter + projection + sort
q1 = {"category": "Electronics", "price": {"$lte": 5000}, "rating.avg": {"$gte": 4.5},
      "stock.BLR-1": {"$gt": 0}}
show("find(): Electronics <= Rs 5000, rating >= 4.5, in stock at BLR-1 (top 5 by rating)",
     db.products.find(q1, {"_id": 0, "sku": 1, "name": 1, "price": 1, "rating": 1})
               .sort([("rating.avg", -1), ("rating.count", -1)]).limit(5))
log(f"  matched: {db.products.count_documents(q1)}")

# Search 2: query inside embedded array
q2 = {"category": "Fashion", "variants": {"$elemMatch": {"size": "M", "color": "black", "qty": {"$gt": 10}}}}
show("$elemMatch: Fashion items with size M, black, qty > 10 (first 3)",
     db.products.find(q2, {"_id": 0, "sku": 1, "name": 1, "price": 1}).limit(3))
log(f"  matched: {db.products.count_documents(q2)}")

# Search 3: full-text search
db.products.create_index([("name", TEXT), ("tags", TEXT)])
show("$text search 'pressure cooker' (first 3)",
     db.products.find({"$text": {"$search": "\"pressure cooker\""}},
                      {"_id": 0, "sku": 1, "name": 1, "price": 1}).limit(3))

# Update
r = db.products.update_one({"sku": "SKU999999"},
                           {"$set": {"price": 11499}, "$inc": {"stock.BLR-1": 20},
                            "$push": {"reviews": {"user": "user42", "stars": 5}},
                            "$addToSet": {"tags": "sale"}})
show(f"update_one ($set price, $inc stock, $push review): modified={r.modified_count}",
     db.products.find({"sku": "SKU999999"}, {"_id": 0, "name": 1, "price": 1, "stock": 1, "reviews": 1, "tags": 1}))
r = db.products.update_many({"category": "Books", "book_language": "Kannada"}, {"$mul": {"price": 0.9}})
log(f"\nupdate_many: 10% off all Kannada books -> modified {r.modified_count} documents")

# Delete
r = db.products.delete_many({"rating.count": {"$gte": 10}, "rating.avg": {"$lt": 3.0}})
log(f"delete_many: delisted {r.deleted_count} poorly rated products (avg < 3.0 from >= 10 reviews)")
log(f"documents now in collection: {db.products.count_documents({})}")

# Aggregation pipeline
pipe = [{"$match": {"rating.count": {"$gte": 5}}},
        {"$group": {"_id": "$category", "products": {"$sum": 1},
                    "avg_price": {"$avg": "$price"}, "avg_rating": {"$avg": "$rating.avg"},
                    "total_stock": {"$sum": {"$add": ["$stock.BLR-1", "$stock.BLR-2", "$stock.MUM-1"]}}}},
        {"$project": {"products": 1, "avg_price": {"$round": ["$avg_price", 0]},
                      "avg_rating": {"$round": ["$avg_rating", 2]}, "total_stock": 1}},
        {"$sort": {"avg_rating": -1}}]
show("aggregate(): per-category summary (products with >= 5 reviews)", db.products.aggregate(pipe))

# ------------------------------------------------------- indexes and explain()
log("\n=== Query performance: index vs collection scan ===")
q = {"category": "Electronics", "price": {"$lte": 5000}}
def explain(q):
    e = db.command("explain", {"find": "products", "filter": q}, verbosity="executionStats")
    s = e["executionStats"]
    stage = e["queryPlanner"]["winningPlan"]
    while "inputStage" in stage: stage = stage["inputStage"]
    return stage["stage"], s["totalDocsExamined"], s["nReturned"], s["executionTimeMillis"]
before = explain(q)
db.products.create_index([("category", ASCENDING), ("price", ASCENDING)])
after = explain(q)
log(f"{'':<22}{'plan':<10}{'docs examined':>15}{'returned':>10}{'time ms':>9}")
log(f"{'without index':<22}{before[0]:<10}{before[1]:>15}{before[2]:>10}{before[3]:>9}")
log(f"{'with {category,price}':<22}{after[0]:<10}{after[1]:>15}{after[2]:>10}{after[3]:>9}")

# --------------------------------------------------- Task 3: relational version
log("\n=== Task 3: same catalog in a relational database (PostgreSQL) ===")
pg = psycopg2.connect(host="127.0.0.1", user=os.getlogin(), dbname="postgres")
pg.autocommit = True
cur = pg.cursor()
cur.execute("""
DROP TABLE IF EXISTS attributes, variants, reviews, stock, products;
CREATE TABLE products (sku TEXT PRIMARY KEY, name TEXT, category TEXT, brand TEXT, price NUMERIC);
CREATE TABLE stock    (sku TEXT REFERENCES products, warehouse TEXT, qty INT, PRIMARY KEY (sku, warehouse));
CREATE TABLE reviews  (sku TEXT REFERENCES products, username TEXT, stars INT);
CREATE TABLE variants (sku TEXT REFERENCES products, size TEXT, color TEXT, qty INT);
CREATE TABLE attributes (sku TEXT REFERENCES products, attr TEXT, value TEXT);  -- EAV for category-specific fields
""")
P, S, R, V, A = [], [], [], [], []
for d in db.products.find():
    P.append((d["sku"], d["name"], d["category"], d["brand"], d["price"]))
    S += [(d["sku"], w, q) for w, q in d["stock"].items()]
    R += [(d["sku"], f"user{k}", st) for k, st in enumerate(ALL_RATINGS.get(d["sku"], []))]
    V += [(d["sku"], v["size"], v["color"], v["qty"]) for v in d.get("variants", [])]
    extra = {k: v for k, v in d.items() if k in ("specs", "author", "isbn", "pages", "book_language", "material", "dimensions_cm")}
    A += [(d["sku"], k, json.dumps(v)) for k, v in extra.items()]
for t_, rows in (("products", P), ("stock", S), ("reviews", R), ("variants", V), ("attributes", A)):
    execute_values(cur, f"INSERT INTO {t_} VALUES %s", rows, page_size=5000)
cur.execute("""CREATE INDEX ix_rev ON reviews(sku); CREATE INDEX ix_var ON variants(sku);
               CREATE INDEX ix_attr ON attributes(sku); CREATE INDEX ix_cat ON products(category, price);
               ANALYZE;""")
for t_ in ["products", "stock", "reviews", "variants", "attributes"]:
    cur.execute(f"SELECT COUNT(*) FROM {t_}")
    log(f"  table {t_:<11} rows: {cur.fetchone()[0]}")

sql_page = """
SELECT p.sku, p.name, p.price,
       (SELECT AVG(stars) FROM reviews r WHERE r.sku = p.sku)      AS avg_rating,
       (SELECT SUM(qty)   FROM stock s   WHERE s.sku = p.sku)      AS total_stock,
       (SELECT string_agg(size||'/'||color||':'||qty, ',') FROM variants v WHERE v.sku = p.sku) AS variants,
       (SELECT string_agg(attr||'='||value, ',') FROM attributes a WHERE a.sku = p.sku)       AS attrs
FROM products p WHERE p.sku = %s"""
sql_list = """
SELECT p.sku, p.name, p.price, AVG(r.stars) AS avg_rating
FROM products p
JOIN reviews r ON r.sku = p.sku
JOIN stock s   ON s.sku = p.sku AND s.warehouse = 'BLR-1' AND s.qty > 0
WHERE p.category = 'Electronics' AND p.price <= 5000
GROUP BY p.sku HAVING AVG(r.stars) >= 4.5"""

skus = [d["sku"] for d in db.products.find({}, {"sku": 1}).limit(2000)]
db.products.create_index("sku", unique=True)
def timeit(fn, reps):
    t = time.perf_counter()
    for i in range(reps): fn(i)
    return (time.perf_counter() - t) / reps * 1000

m_page = timeit(lambda i: db.products.find_one({"sku": skus[i]}), 2000)
def pg_one(sql, args=None):
    cur.execute(sql, args); return cur.fetchall()
s_page = timeit(lambda i: pg_one(sql_page, (skus[i],)), 2000)
m_list = timeit(lambda i: list(db.products.find(q1)), 50)
s_list = timeit(lambda i: pg_one(sql_list), 50)
log("\nOperation (avg over repeated runs)          MongoDB      PostgreSQL (normalised)")
log(f"Product page (1 product, all details)      {m_page:6.3f} ms   {s_page:6.3f} ms  (1 doc read vs 5 tables)")
log(f"Filtered listing (Electronics, rating>=4.5) {m_list:6.2f} ms   {s_list:6.2f} ms  (rating pre-computed vs JOIN + GROUP BY)")
log(f"  rows returned: MongoDB {len(list(db.products.find(q1)))}, PostgreSQL {len(pg_one(sql_list))}")
OUT.close()
