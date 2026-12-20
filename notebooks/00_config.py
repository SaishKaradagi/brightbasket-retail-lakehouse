# Databricks notebook source

# MAGIC %md
# MAGIC # 00_config: project names and paths (Module 2)
# MAGIC
# MAGIC This notebook holds every name and path used by the BrightBasket project, defined **once**.
# MAGIC Every other notebook loads it with `%run ./00_config`, so if a name changes we change it here only.
# MAGIC
# MAGIC | Variable | Used for |
# MAGIC |---|---|
# MAGIC | `sfx` | Personal suffix that makes every object name unique in the shared metastore |
# MAGIC | `storage_account` | ADLS Gen2 account `sgbb<sfx>` |
# MAGIC | `loc_landing`, `loc_external`, `loc_managed` | External location names for the three containers |
# MAGIC | `storage_credential` | Storage credential `bb_<sfx>_adls_cred` |
# MAGIC | `pipeline_name` | Lakeflow pipeline `bb_<sfx>_shipments_pipeline` |
# MAGIC | `job_name` | Daily medallion job `bb_<sfx>_daily_medallion` |
# MAGIC | `cluster_name` | Dev cluster `bb-<sfx>-dev` |
# MAGIC | `landing_path`, `external_path`, `managed_path` | ABFSS URIs for the three containers |
# MAGIC | `catalog` | Unity Catalog catalog `bb_<sfx>` |
# MAGIC | `secret_scope` | Databricks secret scope `bb-<sfx>-secrets` |
# MAGIC | `orders_checkpoint`, `orders_schema_location` | Auto Loader checkpoint and schema paths for bronze orders |
# MAGIC | `audit_path` | Audit log path under external container |
# MAGIC | `carriers_parquet_path` | Bronze carriers Parquet landing path |
# MAGIC | `order_items_path` | Silver order items path |
# MAGIC | `sandbox_path` | Sandbox orders path |
# MAGIC | `demo_external_path` | Demo external table path |
# MAGIC | `checkpoint_root` | Auto Loader state, one sub-folder per stream |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Object names
# MAGIC
# MAGIC All names follow the naming table in the project brief. Only `sfx` needs to change if your suffix is different.

# COMMAND ----------

# Personal suffix: 4 to 6 lowercase letters or digits. Change only this line if needed.
sfx = "sangamesh"

storage_account    = f"sgbb{sfx}"
catalog            = f"bb_{sfx}"
secret_scope       = f"bb-{sfx}-secrets"
storage_credential = f"bb_{sfx}_adls_cred"
loc_landing        = f"bb_{sfx}_landing"
loc_external       = f"bb_{sfx}_external"
loc_managed        = f"bb_{sfx}_managed"
pipeline_name      = f"bb_{sfx}_shipments_pipeline"
job_name           = f"bb_{sfx}_daily_medallion"
cluster_name       = f"bb-{sfx}-dev"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Container URIs and folder paths
# MAGIC
# MAGIC We use the `abfss://` scheme (ADLS Gen2 driver, TLS encrypted). Each stream gets its own checkpoint folder under
# MAGIC `external/_checkpoints/` so that no two streams share state. Table folders never overlap each other or the catalog's managed storage.

# COMMAND ----------

landing_path  = f"abfss://landing@{storage_account}.dfs.core.windows.net/"
external_path = f"abfss://external@{storage_account}.dfs.core.windows.net/"
managed_path  = f"abfss://managed@{storage_account}.dfs.core.windows.net/"

checkpoint_root        = f"{external_path}_checkpoints/"
orders_checkpoint      = f"{checkpoint_root}bronze_orders_raw/checkpoint/"
orders_schema_location = f"{checkpoint_root}bronze_orders_raw/schema/"
audit_path             = f"{external_path}_audit/"

carriers_parquet_path = f"{external_path}bronze/carriers_parquet/"
order_items_path      = f"{external_path}silver/order_items/"
sandbox_path          = f"{external_path}sandbox/orders_sandbox/"
demo_external_path    = f"{external_path}demo/demo_external/"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Make the project catalog the session default
# MAGIC
# MAGIC Once notebook 03 has created the catalog, every notebook that runs this config works inside `bb_<sfx>`
# MAGIC and can use short names such as `bronze.customers_raw`. Before the catalog exists we only print a message,
# MAGIC so this notebook is safe to run at any stage.

# COMMAND ----------

if spark.sql(f"SHOW CATALOGS LIKE '{catalog}'").count() > 0:
    spark.sql(f"USE CATALOG {catalog}")
    print(f"Default catalog set to: {catalog}")
else:
    print(f"Catalog {catalog} does not exist yet. This is expected before notebook 03 runs.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Print the configuration
# MAGIC
# MAGIC A quick visual check of the values. Only names and paths are printed, never a secret.

# COMMAND ----------

print(f"Storage account : {storage_account}")
print(f"Catalog         : {catalog}")
print(f"Secret scope    : {secret_scope}")
print(f"Landing         : {landing_path}")
print(f"External        : {external_path}")
print(f"Managed         : {managed_path}")
print(f"Checkpoint root : {checkpoint_root}")
