# Databricks notebook source

# MAGIC %md
# MAGIC # 06_silver_transformations: clean, validate and upsert (Module 6)
# MAGIC
# MAGIC | Silver object | How it is built | Why |
# MAGIC |---|---|---|
# MAGIC | `silver.customers` | PySpark overwrite | Snapshot source: trim, proper case, lower-case email, typed date, `full_name`, one row per customer |
# MAGIC | `silver.products` | PySpark overwrite | Latest load per product, decimal prices, boolean flag, `list_margin_pct` |
# MAGIC | `silver.carriers` | PySpark overwrite | Typed copy of `bronze.carriers_csv_ext` |
# MAGIC | `silver.orders` | MERGE with the **Delta Lake Python API** | One row per order; inserts new orders and updates an order **only when the incoming record is newer** |
# MAGIC | `silver.order_items` | MERGE written in **SQL** | External Delta table, one row per order line; inserts only lines not loaded yet |
# MAGIC | `silver.orders_quarantine` | PySpark overwrite | Every rejected order with its reason |
# MAGIC
# MAGIC **Order of work for orders:** keep the newest event per order, then validate, then MERGE. Rejected rows never reach `silver.orders` or `silver.order_items`.
# MAGIC We use window functions, higher-order array functions and built-in column functions; no Python UDFs.
# MAGIC
# MAGIC **Widget `run_day2_simulation`:** leave it on `no` for the normal run and for the job. Set it to `yes` once to land day 2 and rerun notebooks 04, 05 and 06 (Module 6, task 6).

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Load the project configuration

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %md
# MAGIC # 00_config: project names and paths (Module 2)
# MAGIC
# MAGIC This notebook holds every name and path used by the BrightBasket project, defined **once**.
# MAGIC Every other notebook loads it with `%run ./00_config`, so if a name changes we change it here only.
# MAGIC
# MAGIC | Variable | Used for |
# MAGIC |---|---|
# MAGIC | `sfx` | Personal suffix that makes every object name unique in the shared metastore |
# MAGIC | `storage_account` | ADLS Gen2 account `stbb<sfx>dl` |
# MAGIC | `landing_path`, `external_path`, `managed_path` | The three containers |
# MAGIC | `catalog` | Unity Catalog catalog `bb_<sfx>` |
# MAGIC | `secret_scope` | Databricks secret scope `bb-<sfx>-secrets` |
# MAGIC | `checkpoint_root` | Auto Loader state, one sub-folder per stream |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Object names
# MAGIC
# MAGIC All names follow the naming table in the project brief. Only `sfx` needs to change if your suffix is different.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Container URIs and folder paths
# MAGIC
# MAGIC We use the `abfss://` scheme (ADLS Gen2 driver, TLS encrypted). Each stream gets its own checkpoint folder under
# MAGIC `external/_checkpoints/` so that no two streams share state. Table folders never overlap each other or the catalog's managed storage.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Make the project catalog the session default
# MAGIC
# MAGIC Once notebook 03 has created the catalog, every notebook that runs this config works inside `bb_<sfx>`
# MAGIC and can use short names such as `bronze.customers_raw`. Before the catalog exists we only print a message,
# MAGIC so this notebook is safe to run at any stage.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Print the configuration
# MAGIC
# MAGIC A quick visual check of the values. Only names and paths are printed, never a secret.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Widget that controls the day-2 simulation
# MAGIC
# MAGIC A dropdown with a safe default of `no`. The Lakeflow Job never sets it, so the job never re-lands files from this notebook.

# COMMAND ----------

dbutils.widgets.dropdown("run_day2_simulation", "no", ["no", "yes"], "Run day-2 simulation")
run_day2_simulation = dbutils.widgets.get("run_day2_simulation")
print(f"run_day2_simulation = {run_day2_simulation}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Read the task value from the upstream Bronze task
# MAGIC
# MAGIC Inside the job, this returns the number of order rows `bronze_orders_autoloader` ingested.
# MAGIC When run interactively there is no upstream task, so `debugValue` gives a safe default of -1.

# COMMAND ----------

# Inside the job this reads the upstream task value. When started with dbutils.notebook.run
# (day-2 simulation) there is no upstream task key and get() raises, so fall back to -1.
try:
    orders_rows_ingested = dbutils.jobs.taskValues.get(
        taskKey="bronze_orders_autoloader",
        key="orders_rows_ingested",
        default=-1,
        debugValue=-1
    )
except Exception:
    orders_rows_ingested = -1
print(f"Value received from bronze_orders_autoloader (orders_rows_ingested): {orders_rows_ingested}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Imports

# COMMAND ----------

import json
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ## silver.customers
# MAGIC
# MAGIC ### Step 5: Clean the customer snapshot
# MAGIC
# MAGIC - `trim` removes the stray spaces, `initcap` fixes the casing of names
# MAGIC - `lower(trim(email))` normalises emails
# MAGIC - `signup_date` becomes a real `date`
# MAGIC - `full_name` is built from the cleaned names

# COMMAND ----------

customers_clean = (spark.table("bronze.customers_raw")
    .select(
        F.trim("customer_id").alias("customer_id"),
        F.initcap(F.trim("first_name")).alias("first_name"),
        F.initcap(F.trim("last_name")).alias("last_name"),
        F.lower(F.trim("email")).alias("email"),
        F.trim("city").alias("city"),
        F.upper(F.trim("state")).alias("state"),
        F.trim("segment").alias("segment"),
        F.trim("loyalty_tier").alias("loyalty_tier"),
        F.to_date(F.col("signup_date").cast("string")).alias("signup_date"),
        "source_file",
        "ingested_at")
    .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6: Keep one row per customer
# MAGIC
# MAGIC The CRM export has 4 duplicate rows. `row_number()` over a window partitioned by `customer_id` keeps exactly one row per key.
# MAGIC Expected: 254 rows in Bronze become 250 rows in Silver.

# COMMAND ----------

w_customer = Window.partitionBy("customer_id").orderBy(F.col("ingested_at").desc(), F.col("source_file").desc())

silver_customers = (customers_clean
    .withColumn("rn", F.row_number().over(w_customer))
    .filter("rn = 1")
    .select("customer_id", "first_name", "last_name", "full_name", "email", "city", "state",
            "segment", "loyalty_tier", "signup_date", "source_file")
)
print(f"Bronze rows: {customers_clean.count()} | Silver customers: {silver_customers.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7: Write `silver.customers` (overwrite)
# MAGIC
# MAGIC Overwrite is correct for a snapshot: the table is rebuilt each run, so a rerun never duplicates rows.

# COMMAND ----------

(silver_customers.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.customers"))

spark.sql("COMMENT ON TABLE silver.customers IS 'Cleaned customers: trimmed, proper case, lower-case email, one row per customer_id'")
display(spark.table("silver.customers").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## silver.products
# MAGIC
# MAGIC ### Step 8: Latest version of each product, with proper types
# MAGIC
# MAGIC `bronze.products_raw` keeps every catalog file. The window keeps the most recently ingested row per `product_id`.
# MAGIC Prices become `DECIMAL(10,2)` (exact money values), `is_active` a boolean, `launched_on` a date.
# MAGIC `list_margin_pct = (list_price - unit_cost) / list_price * 100`, rounded to 1 decimal.

# COMMAND ----------

w_product = Window.partitionBy("product_id").orderBy(F.col("ingested_at").desc(), F.col("source_file").desc())

silver_products = (spark.table("bronze.products_raw")
    .withColumn("rn", F.row_number().over(w_product))
    .filter("rn = 1")
    .select(
        F.trim("product_id").alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),
        F.trim("brand").alias("brand"),
        F.col("unit_cost").cast("decimal(10,2)").alias("unit_cost"),
        F.col("list_price").cast("decimal(10,2)").alias("list_price"),
        F.col("is_active").cast("string").cast("boolean").alias("is_active"),
        F.to_date(F.col("launched_on").cast("string")).alias("launched_on"),
        "source_file")
    .withColumn("list_margin_pct",
                F.round((F.col("list_price") - F.col("unit_cost")) / F.col("list_price") * 100, 1).cast("decimal(5,1)"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 9: Write `silver.products` (overwrite)

# COMMAND ----------

(silver_products.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.products"))

spark.sql("COMMENT ON TABLE silver.products IS 'One row per product from the latest catalog load, typed prices and list margin'")
display(spark.table("silver.products").orderBy("product_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## silver.carriers
# MAGIC
# MAGIC ### Step 10: Typed carrier reference data from the CSV external table
# MAGIC
# MAGIC The KPI view in the Lakeflow pipeline joins to this table.

# COMMAND ----------

silver_carriers = (spark.table("bronze.carriers_csv_ext")
    .select(
        F.trim("carrier_id").alias("carrier_id"),
        F.trim("carrier_name").alias("carrier_name"),
        F.trim("service_level").alias("service_level"),
        F.col("sla_days").cast("int").alias("sla_days"),
        F.upper(F.trim("hq_country")).alias("hq_country"))
    .dropDuplicates(["carrier_id"])
)

(silver_carriers.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.carriers"))

spark.sql("COMMENT ON TABLE silver.carriers IS 'Typed carrier reference data with SLA days'")
display(spark.table("silver.carriers"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## silver.orders, silver.order_items and silver.orders_quarantine
# MAGIC
# MAGIC ### Step 11: Keep only the newest event per order
# MAGIC
# MAGIC An order appears again in a later file when its status changes, and the files contain duplicate events.
# MAGIC We rank the events of each `order_id` by `updated_at` (newest first) and keep rank 1. This happens **before** validation,
# MAGIC so we validate the version we would actually store.

# COMMAND ----------

w_order = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("ingested_at").desc())

orders_latest = (spark.table("bronze.orders_raw")
    .withColumn("rn", F.row_number().over(w_order))
    .filter("rn = 1")
    .drop("rn")
)
print(f"Bronze order events: {spark.table('bronze.orders_raw').count()} | distinct orders: {orders_latest.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 12: Validate each order without exploding the items array
# MAGIC
# MAGIC - missing `customer_id`
# MAGIC - `order_status` not in the known list
# MAGIC - any line with `quantity <= 0`, checked with the higher-order function `exists` directly on the `items` array
# MAGIC
# MAGIC `reject_reason` is null for a valid order.

# COMMAND ----------

valid_statuses = ["PLACED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]

orders_checked = orders_latest.withColumn(
    "reject_reason",
    F.when(F.col("customer_id").isNull(), F.lit("missing customer_id"))
     .when(~F.col("order_status").isin(valid_statuses), F.lit("unknown order_status"))
     .when(F.exists("items", lambda item: item["quantity"] <= 0), F.lit("non-positive quantity"))
)

orders_valid    = orders_checked.filter(F.col("reject_reason").isNull())
orders_rejected = orders_checked.filter(F.col("reject_reason").isNotNull())

display(orders_checked.groupBy("reject_reason").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 13: Write `silver.orders_quarantine`
# MAGIC
# MAGIC Rejected orders are kept with their reason so the source team can fix them. Overwrite keeps it rerun-safe.
# MAGIC Expected after day 2: 3 missing `customer_id` and 2 non-positive quantity.

# COMMAND ----------

quarantine = orders_rejected.select(
    "order_id", "customer_id", "order_ts", "order_status", "channel", "payment_method",
    "shipping_city", "shipping_state", "items", "updated_at", "source_file", "reject_reason",
    F.current_timestamp().alias("quarantined_at"))

(quarantine.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.orders_quarantine"))

spark.sql("COMMENT ON TABLE silver.orders_quarantine IS 'Rejected orders with the reason: missing customer_id, unknown order_status or non-positive quantity'")
display(spark.table("silver.orders_quarantine"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 14: Build the order header rows
# MAGIC
# MAGIC Order-level values are computed from the array with higher-order functions, without exploding it:
# MAGIC `size` for `line_count`, `aggregate` for `units` and for `order_total` (exact `DECIMAL(12,2)` money).

# COMMAND ----------

orders_source = orders_valid.select(
    "order_id",
    "customer_id",
    "order_ts",
    F.to_date("order_ts").alias("order_date"),
    "order_status",
    "channel",
    "payment_method",
    "shipping_city",
    "shipping_state",
    F.size("items").alias("line_count"),
    F.aggregate("items", F.lit(0).cast("bigint"),
                lambda acc, item: acc + item["quantity"]).cast("int").alias("units"),
    F.aggregate("items", F.lit(0).cast("decimal(12,2)"),
                lambda acc, item: (acc + item["quantity"] * item["unit_price"]).cast("decimal(12,2)")).alias("order_total"),
    "updated_at",
    "source_file"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 15: Create `silver.orders` with Change Data Feed enabled
# MAGIC
# MAGIC We create the table once, with explicit types, so the schema is a contract and does not drift.
# MAGIC `delta.enableChangeDataFeed = true` from the start means every insert and update is recorded; notebook 07 uses this feed.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS silver.orders (
# MAGIC     order_id        STRING,
# MAGIC     customer_id     STRING,
# MAGIC     order_ts        TIMESTAMP,
# MAGIC     order_date      DATE,
# MAGIC     order_status    STRING,
# MAGIC     channel         STRING,
# MAGIC     payment_method  STRING,
# MAGIC     shipping_city   STRING,
# MAGIC     shipping_state  STRING,
# MAGIC     line_count      INT,
# MAGIC     units           INT,
# MAGIC     order_total     DECIMAL(12,2),
# MAGIC     updated_at      TIMESTAMP,
# MAGIC     source_file     STRING
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'One row per order with its latest status, maintained by MERGE; Change Data Feed enabled'
# MAGIC TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 16: Add the CHECK constraint `order_total >= 0` (only once)
# MAGIC
# MAGIC `ALTER TABLE ... ADD CONSTRAINT` fails if the constraint already exists, so we look for it in the table properties first.
# MAGIC Delta stores constraints as `delta.constraints.<name>`.

# COMMAND ----------

existing = (spark.sql("SHOW TBLPROPERTIES silver.orders")
            .filter("key = 'delta.constraints.order_total_non_negative'")
            .count())

if existing == 0:
    spark.sql("ALTER TABLE silver.orders ADD CONSTRAINT order_total_non_negative CHECK (order_total >= 0)")
    print("CHECK constraint order_total_non_negative added")
else:
    print("CHECK constraint order_total_non_negative already exists")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 17: MERGE into `silver.orders` with the Delta Lake Python API
# MAGIC
# MAGIC - `whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")`: update an existing order **only if the incoming record is newer**.
# MAGIC   An older or identical event changes nothing, so reruns and late duplicates are harmless.
# MAGIC - `whenNotMatchedInsertAll()`: insert orders we have not seen before.
# MAGIC
# MAGIC The source has exactly one row per `order_id` (Step 11), which MERGE requires.

# COMMAND ----------

orders_target = DeltaTable.forName(spark, "silver.orders")

(orders_target.alias("t")
    .merge(orders_source.alias("s"), "t.order_id = s.order_id")
    .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
    .whenNotMatchedInsertAll()
    .execute())

print("MERGE into silver.orders completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 18: MERGE operation metrics for `silver.orders`
# MAGIC
# MAGIC The latest history entry holds the metrics of the MERGE we just ran. Day 1 should insert 1,837 orders.
# MAGIC Day 2 should insert the new orders and update the orders whose status changed. A rerun should show 0 inserted and 0 updated.

# COMMAND ----------

last_commit = spark.sql("DESCRIBE HISTORY silver.orders LIMIT 1").first()
metrics = last_commit["operationMetrics"]
print(f"Version {last_commit['version']} | operation {last_commit['operation']}")
print(f"  rows inserted : {metrics.get('numTargetRowsInserted')}")
print(f"  rows updated  : {metrics.get('numTargetRowsUpdated')}")
print(f"  source rows   : {metrics.get('numSourceRows')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 19: Prepare the order lines as a temporary view
# MAGIC
# MAGIC `posexplode` turns the `items` array into one row per line and gives the position, so `line_no` is position + 1.
# MAGIC `line_amount = quantity * unit_price` as `DECIMAL(12,2)`. Only valid orders are used.
# MAGIC The temporary view lets the next SQL cell read this DataFrame.

# COMMAND ----------

order_items_source = (orders_valid
    .select("order_id",
            F.to_date("order_ts").alias("order_date"),
            F.posexplode("items").alias("pos", "item"))
    .select("order_id",
            (F.col("pos") + 1).cast("int").alias("line_no"),
            F.col("item.product_id").alias("product_id"),
            F.col("item.quantity").cast("int").alias("quantity"),
            F.col("item.unit_price").cast("decimal(10,2)").alias("unit_price"),
            "order_date")
    .withColumn("line_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)"))
    .select("order_id", "line_no", "product_id", "quantity", "unit_price", "line_amount", "order_date")
)
order_items_source.createOrReplaceTempView("v_order_items_source")
print(f"Order lines in this batch: {order_items_source.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 20: Create the external Delta table `silver.order_items`
# MAGIC
# MAGIC The files live at `external/silver/order_items/`, a path we control. Other tools can read the lines there and
# MAGIC the data survives a `DROP TABLE`. Notebook 07 also inspects its transaction log by path, which needs an external table.

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS silver.order_items (
        order_id     STRING,
        line_no      INT,
        product_id   STRING,
        quantity     INT,
        unit_price   DECIMAL(10,2),
        line_amount  DECIMAL(12,2),
        order_date   DATE
    )
    USING DELTA
    LOCATION '{order_items_path}'
    COMMENT 'One row per order line (external Delta table), insert-only MERGE on order_id and line_no'
""")
print(f"silver.order_items ready at {order_items_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 21: MERGE written in SQL: insert only lines not yet loaded
# MAGIC
# MAGIC The key of a line is `(order_id, line_no)`. Lines of an order do not change when its status changes,
# MAGIC so we only need `WHEN NOT MATCHED THEN INSERT`. A rerun inserts 0 rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO silver.order_items AS t
# MAGIC USING v_order_items_source AS s
# MAGIC   ON t.order_id = s.order_id
# MAGIC  AND t.line_no  = s.line_no
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 22: MERGE operation metrics for `silver.order_items`

# COMMAND ----------

items_history = spark.sql("DESCRIBE HISTORY silver.order_items").filter("operation = 'MERGE'")
display(items_history
        .select("version", "timestamp",
                F.col("operationMetrics")["numTargetRowsInserted"].alias("rows_inserted"),
                F.col("operationMetrics")["numSourceRows"].alias("source_rows"))
        .orderBy(F.col("version").desc())
        .limit(1))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 23: Quick data checks
# MAGIC
# MAGIC One row per order, no rejected order in Silver, and every line belongs to a Silver order.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM silver.orders)                                            AS orders,
# MAGIC   (SELECT COUNT(DISTINCT order_id) FROM silver.orders)                            AS distinct_orders,
# MAGIC   (SELECT COUNT(*) FROM silver.orders o JOIN silver.orders_quarantine q USING (order_id)) AS quarantined_in_orders,
# MAGIC   (SELECT COUNT(*) FROM silver.order_items i LEFT ANTI JOIN silver.orders o USING (order_id)) AS orphan_lines;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Day-2 simulation (Module 6, task 6)
# MAGIC
# MAGIC ### Step 24: Land day 2 and rerun notebooks 04, 05 and 06 with `dbutils.notebook.run`
# MAGIC
# MAGIC Runs only when the widget is `yes`.
# MAGIC
# MAGIC 1. `10_simulate_arrival` moves `day2_drop/` files into the landing folders, as if the source systems had sent them.
# MAGIC 2. `04` reloads the batch sources (COPY INTO skips products it already has).
# MAGIC 3. `05` picks up only the new order file through the Auto Loader checkpoint.
# MAGIC 4. `06` runs again with the widget set to `no` (so it does not call itself) and MERGEs the day-2 changes.
# MAGIC
# MAGIC Each child notebook's exit value is printed. Keep this output: it is a Module 6 deliverable.

# COMMAND ----------

if run_day2_simulation == "yes":
    moved = dbutils.notebook.run("./10_simulate_arrival", 600,
                                 {"storage_account": storage_account, "drop_folder": "day2_drop"})
    print(f"10_simulate_arrival  -> files moved: {moved}")

    result_04 = dbutils.notebook.run("./04_bronze_batch_ingestion", 1800)
    print(f"04_bronze_batch_ingestion -> {result_04}")

    result_05 = dbutils.notebook.run("./05_bronze_orders_autoloader", 1800)
    print(f"05_bronze_orders_autoloader -> order rows ingested: {result_05}")

    result_06 = dbutils.notebook.run("./06_silver_transformations", 1800, {"run_day2_simulation": "no"})
    print(f"06_silver_transformations -> {result_06}")
else:
    print("Day-2 simulation skipped (widget run_day2_simulation = no)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 25: MERGE metrics for every load of `silver.orders`
# MAGIC
# MAGIC Shows day 1 and day 2 side by side. MERGE commits with 0 inserted and 0 updated are reruns that changed nothing.

# COMMAND ----------

orders_history = spark.sql("DESCRIBE HISTORY silver.orders").filter("operation = 'MERGE'")
display(orders_history
        .select("version", "timestamp",
                F.col("operationMetrics")["numTargetRowsInserted"].alias("rows_inserted"),
                F.col("operationMetrics")["numTargetRowsUpdated"].alias("rows_updated"),
                F.col("operationMetrics")["numSourceRows"].alias("source_rows"))
        .orderBy("version"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 26: Exit with a JSON summary of Silver row counts
# MAGIC
# MAGIC The job (and `dbutils.notebook.run`) receives this JSON. It also includes the value received from `bronze_orders_autoloader`.

# COMMAND ----------

summary = {table: spark.table(f"silver.{table}").count()
           for table in ["customers", "products", "carriers", "orders", "order_items", "orders_quarantine"]}
summary["orders_rows_ingested_from_bronze_task"] = orders_rows_ingested
print(json.dumps(summary, indent=2))
dbutils.notebook.exit(json.dumps(summary))
