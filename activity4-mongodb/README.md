# Activity 4: E-commerce Product Catalog using MongoDB

**Topic:** MongoDB - document-oriented NoSQL database

## Problem statement

An e-commerce company needs a flexible database to manage product details, prices, ratings, and stock availability. Implementation tasks: (1) Design a product catalog. (2) Perform insert, search, update, and delete operations. (3) Compare document and relational databases. Expected outcome: develop a MongoDB prototype demonstrating product management and query performance.

## Files

| File | What it does |
|------|--------------|
| `catalog_mongodb.py` | **Task 1:** a flexible document schema (category-specific attributes, embedded variants, an embedded rating summary plus recent reviews, per-warehouse stock). **Task 2:** insert, search (filter + projection + sort, `$elemMatch`, `$text`), update, delete, an aggregation pipeline and indexes. **Task 3:** the same catalog normalised into PostgreSQL tables, with the schema, query shape and measured query time compared. Writes `outputs/mongodb_results.txt`. |

## How to run

```bash
docker run -d --name mongo7 -p 27017:27017 mongo:7.0       # MongoDB on localhost:27017
brew services start postgresql@16                          # for the relational comparison
cd activity4-mongodb && python catalog_mongodb.py
```

The script connects to PostgreSQL as your macOS user (`psycopg2.connect(host="127.0.0.1", user=os.getlogin(), dbname="postgres")`),
which is the superuser of a Homebrew install. Change that line if your PostgreSQL user differs. Remove the MongoDB
container afterwards with `docker rm -f mongo7`.

To reproduce the screenshot, open `mongosh mongodb://localhost:27017/shopkart` and run:

```js
db.products.findOne({category:"Fashion"})
db.products.find({category:"Electronics",price:{$lte:5000}}).explain("executionStats").executionStats
```

## Key results

From [`outputs/mongodb_results.txt`](outputs/mongodb_results.txt) (MongoDB 7.0 in Docker, PostgreSQL 16.15):

* 20,000 documents inserted; after the update and delete steps the collection holds **19,987** documents
  (10 % discount applied to 1,617 Kannada books; 14 poorly rated products delisted).
* Search: **22** Electronics products priced <= 5000 with rating >= 4.5 and stock at BLR-1; **608** Fashion items with
  size M, black, quantity > 10 (`$elemMatch`).
* **Index effect:** for the same 415 results, a collection scan examines 19,987 documents, while the
  `{category, price}` index examines exactly 415 (`COLLSCAN` vs `IXSCAN`).
* **Relational comparison:** the same catalog needs five PostgreSQL tables (products 19,987 rows, stock 59,959,
  reviews 400,414, variants 29,940, attributes 34,480). Both databases return the same 22 rows for the filtered
  listing. The script also prints average timings for a product page and the filtered listing; those millisecond
  values vary from run to run, so see the output file for the run in this repository.

## Screenshots

**mongosh: a Fashion product document and the `explain("executionStats")` plan** (the plan uses the `category_1_price_1` index)

![mongosh sample document and explain plan](screenshots/a4_mongo.png)
