# E-commerce ETL Pipeline (Python + Pandas + MySQL)

A small, realistic ETL (Extract → Transform → Load) pipeline that reads
messy raw CSV data from two source files, cleans and validates it,
merges it, computes derived metrics, and loads it into a proper MySQL
schema — followed by a set of SQL analysis queries.

Built as a learning / interview-prep project. It is intentionally kept
to Python, Pandas, NumPy, SQL, and MySQL — no Spark, Airflow, Docker,
or cloud services.

---

## 1. Why this project exists (the short version)

Real-world data never arrives clean. This project simulates that:
`customers.csv` and `orders.csv` contain duplicate rows, missing
values, inconsistent date formats, prices stored as text
(`"Rs.499.00"`), invalid quantities, and orders that reference
customers that don't exist. The pipeline's job is to turn that mess
into two normalized, trustworthy MySQL tables plus a small aggregated
reporting table, ready for SQL analysis.

---

## 2. Project structure

```
data-engineering-etl/
│
├── data/
│   ├── customers.csv        # raw source 1 (messy, intentionally)
│   └── orders.csv           # raw source 2 (messy, intentionally)
│
├── src/
│   ├── config.py            # env vars, paths, logging setup
│   ├── extract.py           # EXTRACT: read + validate raw CSVs
│   ├── transform.py         # TRANSFORM: clean, merge, aggregate
│   ├── load.py               # LOAD: connect to MySQL, insert data
│   └── pipeline.py           # orchestrates extract -> transform -> load
│
├── sql/
│   ├── schema.sql            # CREATE TABLE statements
│   └── analysis.sql          # analytical queries (joins, window fns, etc.)
│
├── logs/
│   └── pipeline.log          # created automatically when the pipeline runs
│
├── .env.example               # template for DB credentials
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 3. Installation

### Prerequisites
- Python 3.9+
- MySQL Server 8.x installed and running locally
- `pip`

### Steps

```bash
# 1. Clone / unzip the project, then move into it
cd data-engineering-etl

# 2. Create and activate a virtual environment
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Set up your environment file
cp .env.example .env
# then open .env and fill in your real local MySQL username/password

# 5. Make sure MySQL server is running
#    (the pipeline will CREATE the database and tables for you -
#     you do not need to create the schema by hand first)
```

Your `.env` should look like:
```
DB_HOST=localhost
DB_PORT=3306
DB_USER=root
DB_PASSWORD=your_actual_password
DB_NAME=ecommerce_etl
```

---

## 4. Running the project

From the project root (with your virtual environment activated):

```bash
python -m src.pipeline
```

This single command will:
1. Extract `data/customers.csv` and `data/orders.csv`
2. Clean and validate both datasets
3. Merge orders against customers to enforce referential integrity
4. Build a `customer_order_summary` aggregation
5. Connect to MySQL, create the schema if it doesn't exist, and load all three tables
6. Print progress to the console and write a full log to `logs/pipeline.log`

You should see output like:
```
2026-01-10 10:02:11 | INFO | src.pipeline | ETL PIPELINE STARTED
2026-01-10 10:02:11 | INFO | src.extract  | Extracted 156 raw customer rows.
...
2026-01-10 10:02:12 | INFO | src.pipeline | ETL PIPELINE COMPLETED SUCCESSFULLY
```

### Running the analysis queries

Once loaded, run the analysis file directly against MySQL:

```bash
mysql -u root -p ecommerce_etl < sql/analysis.sql
```

Or open `sql/analysis.sql` in MySQL Workbench / DBeaver / the `mysql`
CLI and run the queries individually to inspect each result.

### Re-running the pipeline

The pipeline is **idempotent** — `load.py` truncates each table before
inserting, so you can safely run `python -m src.pipeline` again (e.g.
after editing the CSVs) without creating duplicates or hitting primary
key errors.

---

## 5. The Extract → Transform → Load flow, explained

### Extract (`src/extract.py`)
Reads `customers.csv` and `orders.csv` into pandas DataFrames. It does
**no cleaning** — its only responsibilities are:
- Confirming the file exists and isn't empty (`_validate_file`)
- Reading it with `pandas.read_csv`
- Raising a clear `ExtractionError` if anything goes wrong

Keeping extraction "dumb" means the source could later be swapped
(a database table, an API, S3) without touching the transform logic.

### Transform (`src/transform.py`)
This is where most of the real engineering work happens, split into
four functions:

- **`clean_customers(df)`** — strips/standardizes text casing, removes
  duplicate rows (both exact duplicates and duplicate `customer_id`s),
  fills or drops missing values depending on how critical the column
  is, parses inconsistent date formats into `YYYY-MM-DD`, and validates
  email format with a regex, dropping rows that fail.

- **`clean_orders(df)`** — same philosophy applied to orders: strips
  currency symbols out of `unit_price` (e.g. `"Rs.499.00"` → `499.00`),
  converts `quantity`/`unit_price` to numeric types, drops rows with
  non-positive quantity or price (bad data, not just missing data),
  standardizes `order_date`, and computes the calculated column
  `total_amount = quantity * unit_price`.

- **`merge_and_validate(customers_df, orders_df)`** — inner-joins
  orders to customers on `customer_id` purely to check referential
  integrity: any order pointing at a `customer_id` that doesn't exist
  in the cleaned customers table is dropped as an orphan record. The
  two tables are **not** flattened together for loading — they stay
  normalized in MySQL. This merge exists for *validation*, not to
  build a wide denormalized table.

- **`build_customer_order_summary(customers_df, orders_df)`** — a
  `groupby` aggregation that produces one row per customer with their
  total order count, total spend, average order value, and most recent
  order date. This is a common pattern in data engineering: pre-compute
  an aggregated table so downstream dashboards/BI tools don't have to
  scan and re-aggregate the full orders table on every query.

### Load (`src/load.py`)
- `get_connection()` opens a MySQL connection using credentials pulled
  from `.env` via `config.py` — never hardcoded.
- `create_schema(connection)` executes `sql/schema.sql` to create the
  database and tables if they don't already exist.
- `load_customers`, `load_orders`, `load_customer_order_summary` each
  truncate their target table (for idempotency) and insert the
  DataFrame using one batched `executemany()` call rather than
  row-by-row inserts, which would be far slower.

### Orchestration (`src/pipeline.py`)
Calls extract → transform → load in order, with `try/except` around
each stage so a failure at any point produces a clear log message and
exits cleanly instead of leaving the database in a half-loaded state.

---

## 6. Database schema

**`customers`** — one row per validated, deduplicated customer.
**`orders`** — one row per validated order, `customer_id` is a foreign
key into `customers`, includes the calculated `total_amount` column.
**`customer_order_summary`** — one row per customer with pre-aggregated
order metrics, foreign-keyed to `customers`.

See `sql/schema.sql` for full column definitions, types, and indexes.

---

## 7. What each SQL analysis query demonstrates

`sql/analysis.sql` contains 13 queries covering:
- Simple aggregation (total sales, average order value)
- `GROUP BY` (sales by category, by customer, by month)
- `JOIN` (sales by customer, customers with no orders via `LEFT JOIN`)
- `HAVING` (filtering on an aggregated value — top spenders above ₹2000)
- Subqueries (customers above average spend; category % of total revenue)
- Window functions (`RANK() OVER`, and a running/cumulative monthly
  revenue total using `SUM() OVER (ORDER BY ...)`)

---

## 8. Testing performed

Before delivery, the full **Extract → Transform** logic was run
end-to-end against the generated sample data and verified:
- Row counts drop exactly as expected at each cleaning step (duplicates
  removed, invalid records filtered, orphan orders dropped)
- No nulls remain in required columns after cleaning
- Every `customer_id` referenced in the final `orders` DataFrame exists
  in the final `customers` DataFrame (referential integrity holds)
- All dtypes are correct (`int`, `float`, clean date strings) before
  handoff to the load stage
- `load.py` and `schema.sql` were reviewed statically for correct
  column ordering, correct `TRUNCATE`/foreign-key-check handling, and
  valid SQL syntax against MySQL 8 (a live MySQL server was not
  available in the build environment — connect and load end-to-end
  once you have MySQL running locally, following the steps above).

---

## 9. Common Data Engineer interview questions based on this project

1. **Walk me through your ETL pipeline end to end.**
   Extract two raw CSVs → clean/validate each independently → merge to
   enforce referential integrity → aggregate a summary table → load
   three normalized tables into MySQL → analyze with SQL.

2. **Why did you separate extract, transform, and load into different files?**
   Separation of concerns: each stage has one responsibility, is
   independently testable, and a source/destination can be swapped
   (e.g. CSV → API, MySQL → Postgres) without rewriting the others.

3. **How did you handle missing data, and why didn't you use one strategy for everything?**
   The right strategy depends on the column's importance: a missing
   `customer_segment` gets a safe default (`"Regular"`); a missing
   `email` (needed to consider the customer record usable) causes the
   row to be dropped; a missing `unit_price`/`quantity` (can't compute
   revenue without it) is dropped rather than guessed at.

4. **Why compute `total_amount` in pandas instead of in SQL?**
   It's a row-level transformation that belongs with the rest of the
   cleaning logic, and doing it before load means the loaded table is
   immediately usable without every downstream query recomputing it.

5. **Why is there a separate `merge_and_validate` step instead of just loading both tables independently?**
   To catch orphan orders — rows whose `customer_id` doesn't exist —
   *before* they hit MySQL. Even though the foreign key constraint in
   MySQL would also reject them, catching and logging it in Python
   gives a much clearer, earlier error message.

6. **Why did you add a `customer_order_summary` table instead of just running `GROUP BY` in SQL every time?**
   It's a common data-engineering/warehousing pattern: pre-aggregating
   frequently-needed metrics into a small reporting table means
   dashboards and repeated queries don't have to re-scan and
   re-aggregate the full orders table every time.

7. **How do you keep the pipeline idempotent (safe to re-run)?**
   Each load function truncates its target table before inserting, so
   re-running the pipeline never produces duplicate rows or primary-key
   conflicts.

8. **How are database credentials handled securely?**
   They're loaded from a `.env` file via `python-dotenv`, never
   hardcoded in source. `.env` is git-ignored; only `.env.example` (with
   placeholder values) is committed.

9. **What would you change to make this production-grade?**
   Add automated tests (pytest) for each transform function, add
   incremental/upsert loading instead of truncate-and-reload,
   containerize with Docker, and orchestrate scheduled runs with
   something like Airflow — deliberately left out here to keep the
   project focused on core ETL fundamentals.

10. **Why MySQL and not just storing the cleaned CSVs?**
    A relational database enforces data integrity (foreign keys, types,
    constraints) that a CSV can't, and SQL lets you efficiently join,
    aggregate, and index the data for repeated analytical queries.

11. **What's the difference between `WHERE` and `HAVING` in your analysis queries?**
    `WHERE` filters raw rows before aggregation; `HAVING` filters
    *after* `GROUP BY`, on the aggregated value itself — used here to
    find customers whose *total* spend exceeds a threshold, which
    isn't a column that exists until after aggregation.

12. **Explain the window function query you wrote.**
    `RANK() OVER (ORDER BY total_spent DESC)` assigns each customer a
    rank by spend without collapsing the rows the way `GROUP BY` would;
    the running-total query uses `SUM(...) OVER (ORDER BY sales_month)`
    to compute cumulative revenue month over month, in one query
    without a self-join.

---

## 10. Resume description (truthful, based only on what's implemented)

> Built an end-to-end ETL pipeline in Python and MySQL that extracts
> data from multiple raw CSV sources, cleans and validates ~700 records
> (deduplication, missing-value handling, type conversion, date
> standardization, referential-integrity checks), computes calculated
> and aggregated metrics with Pandas, and loads the results into a
> normalized MySQL schema; wrote 13 SQL analysis queries using joins,
> subqueries, `GROUP BY`/`HAVING`, and window functions to surface
> sales trends and top customers.
