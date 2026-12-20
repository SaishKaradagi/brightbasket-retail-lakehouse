# Databricks notebook source

# MAGIC %md
# MAGIC # 05_bronze_orders_autoloader: order events with Auto Loader (Module 5)
# MAGIC
# MAGIC **What:** loads the JSON order events from `landing/orders/` into the managed Delta table `bronze.orders_raw`.
# MAGIC
# MAGIC **Why Auto Loader:** order events arrive several times a day and the schema can grow. Auto Loader (`cloudFiles`)
# MAGIC remembers every file it has processed in its **checkpoint**, so each run picks up only new files. It also infers the schema,
# MAGIC stores it in the schema location, and puts values that do not fit into `_rescued_data` instead of failing.
# MAGIC
# MAGIC **How it runs:** `trigger(availableNow=True)` processes everything new and then stops. This gives batch-style, run-and-stop behaviour
# MAGIC that fits a daily job, while keeping streaming state.
# MAGIC
# MAGIC **Watch out:** the checkpoint under `external/_checkpoints/bronze_orders_raw/` belongs to this stream only.
# MAGIC Deleting or sharing it makes the stream re-read every file and duplicates Bronze.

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
# MAGIC ### Step 2: Count the rows before this run
# MAGIC
# MAGIC We count before and after so we know exactly how many rows this run ingested. On the very first run the table does not exist yet, so the count is 0.

# COMMAND ----------

from pyspark.sql import functions as F

orders_table = f"{catalog}.bronze.orders_raw"
rows_before = spark.table(orders_table).count() if spark.catalog.tableExists(orders_table) else 0
print(f"Rows in bronze.orders_raw before this run: {rows_before}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Define the Auto Loader function
# MAGIC
# MAGIC - `cloudFiles.format = json`: the source files are JSON lines
# MAGIC - `cloudFiles.inferColumnTypes`: infer real types instead of strings
# MAGIC - `cloudFiles.schemaHints`: force `order_ts` and `updated_at` to be timestamps, as the brief requires
# MAGIC - `cloudFiles.schemaLocation`: where Auto Loader stores the inferred schema between runs
# MAGIC - `source_file` and `ingested_at`: the two Bronze lineage columns
# MAGIC - `checkpointLocation`: remembers which files were already processed
# MAGIC - `availableNow=True`: process all new files, then stop

# COMMAND ----------

def ingest_orders_with_autoloader():

    df = (spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "json")
          .option("cloudFiles.inferColumnTypes", "true")
          .option("cloudFiles.schemaLocation", orders_schema_location)
          .option("cloudFiles.schemaHints", "order_ts TIMESTAMP, updated_at TIMESTAMP")
          .load(f"{landing_path}orders/")
          .withColumn("source_file", F.col("_metadata.file_path"))
          .withColumn("ingested_at", F.current_timestamp())
    )

    write_query = (df.writeStream
                   .format("delta")
                   .option("checkpointLocation", orders_checkpoint)
                   .option("mergeSchema", "true")
                   .outputMode("append")
                   .trigger(availableNow=True)
                   .toTable(orders_table)
    )

    write_query.awaitTermination()
    print("Auto Loader run completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Run the ingestion

# COMMAND ----------

ingest_orders_with_autoloader()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5: Add the table comment (SQL cell inside a Python notebook)
# MAGIC
# MAGIC The table is created by the first stream run, so we add the comment afterwards. This also shows a `%sql` magic cell in a Python notebook.

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE bronze.orders_raw IS 'Order events from web, app and marketplace, loaded incrementally by Auto Loader, plus lineage columns';

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6: Rows ingested by this run
# MAGIC
# MAGIC A rerun with no new files must give 0. Day 1 should load 1,840 rows; day 2 adds 328; day 3 adds 207.

# COMMAND ----------

rows_after = spark.table(orders_table).count()
orders_rows_ingested = rows_after - rows_before
print(f"Rows before: {rows_before} | rows after: {rows_after} | ingested by this run: {orders_rows_ingested}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7: Check the inferred schema
# MAGIC
# MAGIC `order_ts` and `updated_at` must be `timestamp`, and `items` an array of structs.

# COMMAND ----------

spark.table(orders_table).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 8: Rows per source file

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT source_file, COUNT(*) AS row_count, MIN(ingested_at) AS first_ingested_at
# MAGIC FROM bronze.orders_raw
# MAGIC GROUP BY source_file
# MAGIC ORDER BY source_file;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 9: The global temporary view from notebook 04 is visible here
# MAGIC
# MAGIC Global temp views live in `global_temp` and are shared across notebooks on the same cluster.
# MAGIC If the cluster restarted after notebook 04 ran, the view is gone: rerun notebook 04 on the same cluster.

# COMMAND ----------

try:
    display(spark.sql("SELECT * FROM global_temp.gv_bronze_inventory"))
    print("Global temporary view gv_bronze_inventory is visible from notebook 05")
except Exception as e:
    print("gv_bronze_inventory not found: run notebook 04 on this cluster first")
    print(f"Error (first 150 chars): {str(e)[:150]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 10: INTENTIONAL FAILURE DEMO: the temporary view from notebook 04 is not visible
# MAGIC
# MAGIC A temporary view belongs to the Spark session of the notebook that created it. The error is caught so "Run all" continues.

# COMMAND ----------

try:
    spark.sql("SELECT * FROM v_customers_quality_flags").count()
    print("UNEXPECTED: the temporary view from notebook 04 is visible")
except Exception as e:
    print("Expected failure: v_customers_quality_flags is session-scoped to notebook 04")
    print(f"Error (first 150 chars): {str(e)[:150]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 11: Publish the task value `orders_rows_ingested`
# MAGIC
# MAGIC In the Lakeflow Job, the task `silver_transform` reads this value from the task `bronze_orders_autoloader`.
# MAGIC When the notebook runs interactively, `taskValues.set` is ignored, which is fine.

# COMMAND ----------

# taskValues.set only works inside a Lakeflow Job task run. When this notebook is started with
# dbutils.notebook.run (day-2 simulation in notebook 06) it raises an error, so we skip it there.
# The exit value in the next step still returns the count to the caller.
try:
    dbutils.jobs.taskValues.set(key="orders_rows_ingested", value=orders_rows_ingested)
    print(f"Task value orders_rows_ingested = {orders_rows_ingested}")
except Exception as e:
    print(f"Task value not set (not running as a job task): orders_rows_ingested = {orders_rows_ingested}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 12: Return the same number as the notebook exit value
# MAGIC
# MAGIC `dbutils.notebook.run` in notebook 06 receives this string.

# COMMAND ----------

dbutils.notebook.exit(str(orders_rows_ingested))
