-- Databricks notebook source

-- MAGIC %md
-- MAGIC # 11_final_validation: object inventory (Module 12)
-- MAGIC
-- MAGIC Proves that every required object exists with the right type and format, using the catalog's `information_schema`.
-- MAGIC Exported the result as CSV under the result. Then terminate the cluster `bb-<sfx>-dev`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 1: Load the project configuration

-- COMMAND ----------

-- MAGIC %run ./00_config

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # 00_config: project names and paths (Module 2)
-- MAGIC
-- MAGIC This notebook holds every name and path used by the BrightBasket project, defined **once**.
-- MAGIC Every other notebook loads it with `%run ./00_config`, so if a name changes we change it here only.
-- MAGIC
-- MAGIC | Variable | Used for |
-- MAGIC |---|---|
-- MAGIC | `sfx` | Personal suffix that makes every object name unique in the shared metastore |
-- MAGIC | `storage_account` | ADLS Gen2 account `stbb<sfx>dl` |
-- MAGIC | `landing_path`, `external_path`, `managed_path` | The three containers |
-- MAGIC | `catalog` | Unity Catalog catalog `bb_<sfx>` |
-- MAGIC | `secret_scope` | Databricks secret scope `bb-<sfx>-secrets` |
-- MAGIC | `checkpoint_root` | Auto Loader state, one sub-folder per stream |

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 1: Object names
-- MAGIC
-- MAGIC All names follow the naming table in the project brief. Only `sfx` needs to change if your suffix is different.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 2: Container URIs and folder paths
-- MAGIC
-- MAGIC We use the `abfss://` scheme (ADLS Gen2 driver, TLS encrypted). Each stream gets its own checkpoint folder under
-- MAGIC `external/_checkpoints/` so that no two streams share state. Table folders never overlap each other or the catalog's managed storage.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 3: Make the project catalog the session default
-- MAGIC
-- MAGIC Once notebook 03 has created the catalog, every notebook that runs this config works inside `bb_<sfx>`
-- MAGIC and can use short names such as `bronze.customers_raw`. Before the catalog exists we only print a message,
-- MAGIC so this notebook is safe to run at any stage.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 4: Print the configuration
-- MAGIC
-- MAGIC A quick visual check of the values. Only names and paths are printed, never a secret.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 2: Every table in bronze, silver and gold with its type and data source format
-- MAGIC
-- MAGIC Expected: external tables for the carriers CSV/Parquet and `silver.order_items`, managed Delta tables for the rest,
-- MAGIC `STREAMING_TABLE` for the pipeline tables and `MATERIALIZED_VIEW` for `gold.carrier_delivery_kpis`.

-- COMMAND ----------

SELECT table_catalog,
       table_schema,
       table_name,
       table_type,
       data_source_format,
       comment
FROM information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold')
ORDER BY table_schema, table_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 3: Row count per table (extra evidence)
-- MAGIC
-- MAGIC A quick check that no table is empty.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC tables = spark.sql("""
-- MAGIC     SELECT table_schema, table_name FROM information_schema.tables
-- MAGIC     WHERE table_schema IN ('bronze', 'silver', 'gold')
-- MAGIC     ORDER BY table_schema, table_name
-- MAGIC """).collect()
-- MAGIC
-- MAGIC def safe_count(name):
-- MAGIC     try:
-- MAGIC         return spark.table(name).count()
-- MAGIC     except Exception:
-- MAGIC         return None  # for example a pipeline table this cluster cannot read: check it in the SQL editor
-- MAGIC
-- MAGIC rows = [(f"{t.table_schema}.{t.table_name}", safe_count(f"{t.table_schema}.{t.table_name}")) for t in tables]
-- MAGIC display(spark.createDataFrame(rows, "table_name STRING, row_count LONG"))
