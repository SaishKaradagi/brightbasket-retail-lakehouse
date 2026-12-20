-- Databricks notebook source

-- MAGIC %md
-- MAGIC # 03_unity_catalog_setup: storage credential, external locations, catalog (Module 4)
-- MAGIC
-- MAGIC **What:** puts all BrightBasket storage under Unity Catalog governance and creates the catalog `bb_<sfx>` with schemas `bronze`, `silver`, `gold`.
-- MAGIC
-- MAGIC **Why:** with Unity Catalog, notebooks never hold a secret. One **storage credential** (backed by the Access Connector's managed identity)
-- MAGIC is wrapped by three **external locations**, one per container. Access is then granted on these objects, and every read and write is audited.
-- MAGIC
-- MAGIC **How:** the storage credential is created once in Catalog Explorer (the only object the brief allows to be created in the UI).
-- MAGIC Everything else is SQL. Names and paths come from `00_config`, so statements that need them are run from short `%python` cells with `spark.sql`.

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
-- MAGIC ### Step 2: Confirm the workspace is attached to a Unity Catalog metastore
-- MAGIC
-- MAGIC A workspace created after 9 November 2023 is attached automatically. This query returns the metastore ID.

-- COMMAND ----------

SELECT current_metastore();

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 3: Check the storage credential created in Catalog Explorer
-- MAGIC
-- MAGIC Created in **Catalog > External data > Credentials > Create credential**, type Azure Managed Identity,
-- MAGIC name `bb_<sfx>_adls_cred`, using the Access Connector resource ID from Module 1.

-- COMMAND ----------

SHOW STORAGE CREDENTIALS;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 4: Create one external location per container
-- MAGIC
-- MAGIC An external location = storage path + storage credential. `IF NOT EXISTS` keeps the cell safe to rerun.
-- MAGIC We create `bb_<sfx>_landing`, `bb_<sfx>_external` and `bb_<sfx>_managed`.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC for loc_name, container in [(loc_landing, "landing"), (loc_external, "external"), (loc_managed, "managed")]:
-- MAGIC     url = f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
-- MAGIC     spark.sql(f"""
-- MAGIC         CREATE EXTERNAL LOCATION IF NOT EXISTS {loc_name}
-- MAGIC         URL '{url}'
-- MAGIC         WITH (CREDENTIAL `{storage_credential}`)
-- MAGIC         COMMENT 'BrightBasket {container} container, governed through {storage_credential}'
-- MAGIC     """)
-- MAGIC     print(f"External location ready: {loc_name} -> {url}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 5: Validate each external location
-- MAGIC
-- MAGIC `LIST` succeeds only if the credential can really reach the container. Also click **Test connection** on each location in Catalog Explorer and take the screenshot for the deliverables.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC for container in ["landing", "external", "managed"]:
-- MAGIC     url = f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
-- MAGIC     entries = spark.sql(f"LIST '{url}'").count()
-- MAGIC     print(f"{container:<9} reachable through Unity Catalog, top-level entries: {entries}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 6: Show the external locations

-- COMMAND ----------

SHOW EXTERNAL LOCATIONS;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 7: Create the catalog with its own managed storage
-- MAGIC
-- MAGIC The metastore may have no managed storage of its own, so the catalog declares `MANAGED LOCATION` in the `managed` container.
-- MAGIC Every managed table in this catalog will store its files there.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"""
-- MAGIC     CREATE CATALOG IF NOT EXISTS {catalog}
-- MAGIC     MANAGED LOCATION '{managed_path}'
-- MAGIC     COMMENT 'BrightBasket lakehouse: Bronze, Silver and Gold layers'
-- MAGIC """)
-- MAGIC spark.sql(f"USE CATALOG {catalog}")
-- MAGIC print(f"Catalog ready and set as default: {catalog}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 8: Create the three schemas, each with a comment
-- MAGIC
-- MAGIC Bronze = data as delivered, Silver = cleaned and validated, Gold = modelled for reporting.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Raw data as delivered plus lineage columns source_file and ingested_at';
CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Typed, cleaned, deduplicated and validated data, one row per business key';
CREATE SCHEMA IF NOT EXISTS gold   COMMENT 'Dimensional model and summaries for reporting';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 9: Check the catalog and schemas

-- COMMAND ----------

SELECT current_catalog(), current_schema();
SHOW SCHEMAS;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Managed vs external tables demonstration
-- MAGIC
-- MAGIC ### Step 10: Clean start for the demo
-- MAGIC
-- MAGIC Drops the demo tables and deletes the demo folder if a previous run left them, so the demo can be rerun.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql("DROP TABLE IF EXISTS bronze.demo_managed")
-- MAGIC spark.sql("DROP TABLE IF EXISTS bronze.demo_external")
-- MAGIC dbutils.fs.rm(demo_external_path, True)
-- MAGIC print("Demo objects reset")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 11: Create a managed table
-- MAGIC
-- MAGIC No `LOCATION`, so Unity Catalog decides where the files go (inside the catalog's managed storage) and owns their lifecycle.

-- COMMAND ----------

CREATE TABLE bronze.demo_managed (id INT, name STRING)
COMMENT 'Throwaway managed table for the managed vs external demo';

INSERT INTO bronze.demo_managed VALUES (1, 'managed row one'), (2, 'managed row two');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 12: Create an external table under `external/demo/`
-- MAGIC
-- MAGIC With `LOCATION`, we own the files. Unity Catalog only stores the table definition.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"""
-- MAGIC     CREATE TABLE bronze.demo_external (id INT, name STRING)
-- MAGIC     LOCATION '{demo_external_path}'
-- MAGIC     COMMENT 'Throwaway external table for the managed vs external demo'
-- MAGIC """)
-- MAGIC spark.sql("INSERT INTO bronze.demo_external VALUES (1, 'external row one'), (2, 'external row two')")
-- MAGIC print("External demo table created")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 13: Compare the two tables
-- MAGIC
-- MAGIC Look at `Type` (MANAGED or EXTERNAL) and `Location` in the output.

-- COMMAND ----------

DESCRIBE TABLE EXTENDED bronze.demo_managed;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 14: Same check for the external table

-- COMMAND ----------

DESCRIBE TABLE EXTENDED bronze.demo_external;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 15: Drop both tables

-- COMMAND ----------

DROP TABLE bronze.demo_managed;
DROP TABLE bronze.demo_external;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 16: What happened to the external table's files?
-- MAGIC
-- MAGIC The files are still in `external/demo/`. Dropping an external table removes only the definition.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(dbutils.fs.ls(demo_external_path))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 17: What happened to the managed table?
-- MAGIC
-- MAGIC The managed table is now soft-deleted. Unity Catalog keeps its files for 7 days, then purges them.
-- MAGIC Inside that window it appears in `SHOW TABLES DROPPED` and can be recovered with `UNDROP`.
-- MAGIC We cannot list the managed files by path because Unity Catalog does not allow path access to managed storage.

-- COMMAND ----------

SHOW TABLES DROPPED IN bronze;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 18: Recover the managed table with UNDROP
-- MAGIC
-- MAGIC If the demo ran before, several dropped copies may exist, so we undrop the most recent one by its table ID.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC dropped = (spark.sql("SHOW TABLES DROPPED IN bronze")
-- MAGIC            .filter(F.col("tableName") == "demo_managed")
-- MAGIC            .orderBy(F.col("deletedAt").desc()))
-- MAGIC latest_id = dropped.first()["tableId"]
-- MAGIC spark.sql(f"UNDROP TABLE WITH ID '{latest_id}'")
-- MAGIC display(spark.sql("SELECT * FROM bronze.demo_managed"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 19: Re-register the external table on its existing files
-- MAGIC
-- MAGIC No column list is needed: Delta reads the schema from the `_delta_log` folder that is still in storage. The data comes back as it was.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"CREATE TABLE bronze.demo_external LOCATION '{demo_external_path}'")
-- MAGIC display(spark.sql("SELECT * FROM bronze.demo_external"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 20: Remove all demo objects and files
-- MAGIC
-- MAGIC The external table's files must be deleted by us, because dropping the table never touches them.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql("DROP TABLE IF EXISTS bronze.demo_managed")
-- MAGIC spark.sql("DROP TABLE IF EXISTS bronze.demo_external")
-- MAGIC dbutils.fs.rm(f"{external_path}demo/", True)
-- MAGIC print("Demo tables dropped and external/demo/ removed")
-- MAGIC display(spark.sql("SHOW TABLES IN bronze"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Summary: managed vs external tables
-- MAGIC
-- MAGIC | | Managed table | External table |
-- MAGIC |---|---|---|
-- MAGIC | Where the files live | Catalog managed storage chosen by Unity Catalog (here the `managed` container) | A path we choose with `LOCATION`, inside an external location |
-- MAGIC | What `DROP TABLE` does | Soft-deletes; files kept 7 days (UNDROP possible), then deleted | Removes the definition only; files stay |
-- MAGIC | Path access allowed? | No, only through the table name | Yes, for users with `READ FILES` / `WRITE FILES` on the external location |
-- MAGIC | When to choose it | Default choice: Unity Catalog handles layout, cleanup and optimisation | Files must be shared with other tools, must outlive the table, or need a fixed path |
