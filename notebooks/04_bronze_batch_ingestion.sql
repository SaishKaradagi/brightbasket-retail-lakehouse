-- Databricks notebook source

-- MAGIC %md
-- MAGIC # 04_bronze_batch_ingestion: batch sources into Bronze (Module 5)
-- MAGIC
-- MAGIC Each source gets the loading technique that matches how it is delivered:
-- MAGIC
-- MAGIC | Bronze object | Source | Technique | Why this technique |
-- MAGIC |---|---|---|---|
-- MAGIC | (exploration) | `landing/carriers/` | `read_files` | Look at the inferred schema before we define any table |
-- MAGIC | `bronze.carriers_csv_ext` | `landing/carriers/` | External table, CSV | Reference file must stay queryable exactly as delivered, with no copy |
-- MAGIC | `bronze.carriers_parquet_ext` | `landing/carriers/` | External Parquet table, CTAS from `read_files` | Columnar, self-describing copy in `external/bronze/` with lineage columns |
-- MAGIC | `bronze.customers_raw` | `landing/customers/` | CTAS over `read_files` (`CREATE OR REPLACE`) | CRM sends a **full snapshot**, so each load replaces the table |
-- MAGIC | `bronze.products_raw` | `landing/products/` | `COPY INTO` | Catalog files arrive now and then; COPY INTO remembers loaded files, so a file is **never loaded twice** |
-- MAGIC
-- MAGIC **Bronze rule:** no business rules. Columns stay as delivered; we only add `source_file` and `ingested_at`.
-- MAGIC **Rerun rule:** every load is idempotent. Run this notebook twice; the second run must not add rows.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 1: Load the project configuration
-- MAGIC
-- MAGIC Sets `bb_<sfx>` as the default catalog, so we can write short names such as `bronze.customers_raw`.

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
-- MAGIC ### Step 2: Explore the carriers file with `read_files`
-- MAGIC
-- MAGIC `read_files` reads files directly by path and infers the schema. We use it to inspect the data before we decide the table definition.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(spark.sql(f"""
-- MAGIC     SELECT * FROM read_files('{landing_path}carriers/', format => 'csv', header => true)
-- MAGIC """))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 3: Inspect the inferred schema
-- MAGIC
-- MAGIC `DESCRIBE QUERY` shows the column names and types `read_files` inferred. `sla_days` comes back as an integer, the rest as strings.
-- MAGIC We use these types in the external table below.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(spark.sql(f"""
-- MAGIC     DESCRIBE QUERY
-- MAGIC     SELECT * FROM read_files('{landing_path}carriers/', format => 'csv', header => true)
-- MAGIC """))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 4: `bronze.carriers_csv_ext`: external table directly over the raw CSV folder
-- MAGIC
-- MAGIC No data is copied: the table is a definition over `landing/carriers/`. If the carrier team replaces the file, the table shows the new content.
-- MAGIC CSV is not self-describing, so we give the schema explicitly. `IF NOT EXISTS` makes it rerun-safe.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"""
-- MAGIC     CREATE TABLE IF NOT EXISTS bronze.carriers_csv_ext (
-- MAGIC         carrier_id    STRING,
-- MAGIC         carrier_name  STRING,
-- MAGIC         service_level STRING,
-- MAGIC         sla_days      INT,
-- MAGIC         hq_country    STRING
-- MAGIC     )
-- MAGIC     USING CSV
-- MAGIC     OPTIONS (header 'true')
-- MAGIC     LOCATION '{landing_path}carriers/'
-- MAGIC     COMMENT 'Carrier reference data: external CSV table over the raw landing folder, read as delivered'
-- MAGIC """)
-- MAGIC display(spark.table("bronze.carriers_csv_ext"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 5: `bronze.carriers_parquet_ext`: external Parquet table created with CTAS from `read_files`
-- MAGIC
-- MAGIC CTAS writes Parquet files into `external/bronze/carriers_parquet/` and adds the lineage columns.
-- MAGIC `_metadata.file_path` is the Unity Catalog way to get the source file name.
-- MAGIC Reference data is static, so `IF NOT EXISTS` skips the load on a rerun. If the table is missing but old files are still there,
-- MAGIC we clear the folder first, because CTAS cannot write into a non-empty location.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC if not spark.catalog.tableExists("bronze.carriers_parquet_ext"):
-- MAGIC     dbutils.fs.rm(carriers_parquet_path, True)
-- MAGIC
-- MAGIC spark.sql(f"""
-- MAGIC     CREATE TABLE IF NOT EXISTS bronze.carriers_parquet_ext
-- MAGIC     USING PARQUET
-- MAGIC     LOCATION '{carriers_parquet_path}'
-- MAGIC     COMMENT 'Carrier reference data copied to Parquet in external/bronze with lineage columns'
-- MAGIC     AS
-- MAGIC     SELECT *,
-- MAGIC            _metadata.file_path AS source_file,
-- MAGIC            current_timestamp() AS ingested_at
-- MAGIC     FROM read_files('{landing_path}carriers/', format => 'csv', header => true)
-- MAGIC """)
-- MAGIC display(spark.table("bronze.carriers_parquet_ext"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 6: `bronze.customers_raw`: CTAS over `read_files` for the full CRM snapshot
-- MAGIC
-- MAGIC The CRM always sends the complete customer list, so the correct load is **replace**, not append.
-- MAGIC `CREATE OR REPLACE TABLE` rebuilds the managed Delta table from the latest files and keeps the table history.
-- MAGIC Messy values (stray spaces, upper-case emails, duplicate rows) are kept as delivered; Silver fixes them.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"""
-- MAGIC     CREATE OR REPLACE TABLE bronze.customers_raw
-- MAGIC     COMMENT 'CRM customer snapshot as delivered (full replace each load) plus lineage columns'
-- MAGIC     AS
-- MAGIC     SELECT *,
-- MAGIC            _metadata.file_path AS source_file,
-- MAGIC            current_timestamp() AS ingested_at
-- MAGIC     FROM read_files('{landing_path}customers/', format => 'csv', header => true)
-- MAGIC """)
-- MAGIC print(f"bronze.customers_raw rows: {spark.table('bronze.customers_raw').count()}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 7: `bronze.products_raw`: create an empty table for COPY INTO
-- MAGIC
-- MAGIC We create a schemaless Delta table. `COPY INTO` with `mergeSchema` sets the columns on the first load.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS bronze.products_raw;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 8: Load the product catalog with `COPY INTO`
-- MAGIC
-- MAGIC `COPY INTO` keeps a record of every file it has loaded. A file that was already loaded is skipped,
-- MAGIC which fixes last quarter's problem where the same catalog file was loaded twice.
-- MAGIC The `SELECT` adds the two lineage columns while keeping every source column.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC copy_into_products = f"""
-- MAGIC     COPY INTO bronze.products_raw
-- MAGIC     FROM (
-- MAGIC         SELECT *,
-- MAGIC                _metadata.file_path AS source_file,
-- MAGIC                current_timestamp() AS ingested_at
-- MAGIC         FROM '{landing_path}products/'
-- MAGIC     )
-- MAGIC     FILEFORMAT = CSV
-- MAGIC     FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true', 'mergeSchema' = 'true')
-- MAGIC     COPY_OPTIONS ('mergeSchema' = 'true')
-- MAGIC """
-- MAGIC display(spark.sql(copy_into_products))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 9: Add the table comment
-- MAGIC
-- MAGIC The table only gets its columns after the first `COPY INTO`, so we set the comment now.

-- COMMAND ----------

COMMENT ON TABLE bronze.products_raw IS 'Product catalog files loaded exactly once with COPY INTO, plus lineage columns';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 10: Rerun proof for COPY INTO
-- MAGIC
-- MAGIC Running the same `COPY INTO` again must report `num_affected_rows = 0`, because the file is already recorded as loaded.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(spark.sql(copy_into_products))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 11: Row counts per source file
-- MAGIC
-- MAGIC Shows which file each Bronze row came from. Expected for day 1: customers 254, products 40, carriers 5.

-- COMMAND ----------

SELECT 'customers_raw' AS table_name, source_file, COUNT(*) AS row_count FROM bronze.customers_raw GROUP BY source_file
UNION ALL
SELECT 'products_raw', source_file, COUNT(*) FROM bronze.products_raw GROUP BY source_file
UNION ALL
SELECT 'carriers_parquet_ext', source_file, COUNT(*) FROM bronze.carriers_parquet_ext GROUP BY source_file
ORDER BY table_name, source_file;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 12: Table details for the external tables (evidence)
-- MAGIC
-- MAGIC `Type` should show EXTERNAL and `Provider` should show `csv` and `parquet`.

-- COMMAND ----------

DESCRIBE TABLE EXTENDED bronze.carriers_csv_ext;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 13: Same check for the Parquet table

-- COMMAND ----------

DESCRIBE TABLE EXTENDED bronze.carriers_parquet_ext;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Views to share intermediate results without creating tables
-- MAGIC
-- MAGIC ### Step 14: Temporary view that flags messy customer rows
-- MAGIC
-- MAGIC A **temporary view** lives only in this notebook's Spark session. It flags names with stray spaces and emails in upper case,
-- MAGIC which tells Silver exactly what it must clean. Expected: 21 flagged rows.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW v_customers_quality_flags AS
SELECT customer_id,
       first_name,
       last_name,
       email,
       (first_name <> trim(first_name) OR last_name <> trim(last_name)) AS has_stray_spaces,
       (email <> lower(email))                                          AS has_upper_case_email
FROM bronze.customers_raw;

SELECT * FROM v_customers_quality_flags WHERE has_stray_spaces OR has_upper_case_email;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 15: Global temporary view `gv_bronze_inventory`
-- MAGIC
-- MAGIC A **global temporary view** is stored in the `global_temp` schema and is visible to every notebook attached to the same cluster
-- MAGIC until the cluster restarts. Notebook 05 reads it to prove the difference.

-- COMMAND ----------

CREATE OR REPLACE GLOBAL TEMP VIEW gv_bronze_inventory AS
SELECT 'bronze.carriers_csv_ext'     AS table_name, 'External CSV table over the raw folder' AS load_method, COUNT(*) AS row_count FROM bronze.carriers_csv_ext
UNION ALL
SELECT 'bronze.carriers_parquet_ext', 'External Parquet table, CTAS from read_files', COUNT(*) FROM bronze.carriers_parquet_ext
UNION ALL
SELECT 'bronze.customers_raw',        'Managed Delta, CTAS over read_files (full replace)', COUNT(*) FROM bronze.customers_raw
UNION ALL
SELECT 'bronze.products_raw',         'Managed Delta, COPY INTO (each file once)', COUNT(*) FROM bronze.products_raw;

SELECT * FROM global_temp.gv_bronze_inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 16: Return a status to the caller
-- MAGIC
-- MAGIC When notebook 06 runs this notebook with `dbutils.notebook.run`, this exit value is returned to it.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC dbutils.notebook.exit("04_bronze_batch_ingestion completed")
