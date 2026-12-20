# Databricks notebook source

# MAGIC %md
# MAGIC # 01_secrets_setup: secret scope and credentials (Module 2)
# MAGIC
# MAGIC **What:** creates the Databricks-backed secret scope `bb-<sfx>-secrets` and stores the five credentials from Module 1.
# MAGIC
# MAGIC **Why this way:** `dbutils.secrets` can only *read* secrets, so we write them with the **Databricks SDK for Python**
# MAGIC (`WorkspaceClient`), which is installed on every cluster and signs in as the notebook user automatically.
# MAGIC
# MAGIC **How we keep values out of the source:** the values are typed into temporary widgets, written to the scope,
# MAGIC and the widgets are removed at the end. No value is ever written in a cell, printed, or saved in the export.
# MAGIC
# MAGIC | Secret key | Holds |
# MAGIC |---|---|
# MAGIC | `sa-access-key` | Storage account key |
# MAGIC | `sas-token` | SAS token for the landing container (without the leading `?`) |
# MAGIC | `sp-client-id` | Service principal application (client) ID |
# MAGIC | `sp-client-secret` | Service principal client secret |
# MAGIC | `tenant-id` | Directory (tenant) ID |
# MAGIC
# MAGIC **How to run:** run cells 1 to 3, paste the five values into the widgets at the top of the notebook,
# MAGIC then run the remaining cells. On a rerun with empty widgets nothing is overwritten.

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
# MAGIC ### Step 2: Create temporary input widgets
# MAGIC
# MAGIC Text widgets give us an input box at the top of the notebook. They start empty (no default value), so nothing sensitive sits in the notebook source.

# COMMAND ----------

dbutils.widgets.text("sa_access_key",    "", "1. Storage account key")
dbutils.widgets.text("sas_token",        "", "2. SAS token (landing)")
dbutils.widgets.text("sp_client_id",     "", "3. SP client ID")
dbutils.widgets.text("sp_client_secret", "", "4. SP client secret")
dbutils.widgets.text("tenant_id",        "", "5. Tenant ID")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Create the secret scope (only if it is missing)
# MAGIC
# MAGIC We list the existing scopes first, so a rerun does not fail with "scope already exists".

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
existing_scopes = [s.name for s in w.secrets.list_scopes()]

if secret_scope in existing_scopes:
    print(f"Secret scope {secret_scope} already exists")
else:
    w.secrets.create_scope(scope=secret_scope)
    print(f"Created secret scope {secret_scope}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Write the five secrets
# MAGIC
# MAGIC Each widget value is read and stored under its key. An empty widget is skipped, so rerunning the notebook keeps the stored values.
# MAGIC The loop prints only the key name.

# COMMAND ----------

secret_widgets = {
    "sa-access-key":    "sa_access_key",
    "sas-token":        "sas_token",
    "sp-client-id":     "sp_client_id",
    "sp-client-secret": "sp_client_secret",
    "tenant-id":        "tenant_id",
}

for secret_key, widget_name in secret_widgets.items():
    value = dbutils.widgets.get(widget_name).strip().lstrip("?")
    if value:
        w.secrets.put_secret(scope=secret_scope, key=secret_key, string_value=value)
        print(f"Stored secret: {secret_key}")
    else:
        print(f"Skipped {secret_key}: widget is empty, the stored value is kept")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5: Remove the widgets
# MAGIC
# MAGIC Removing the widgets clears the typed values from the notebook, so they cannot end up in the DBC export.

# COMMAND ----------

dbutils.widgets.removeAll()
print("Input widgets removed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6: Evidence: list the keys (never the values)
# MAGIC
# MAGIC `dbutils.secrets.list` returns key names only. This output is the Module 2 evidence.

# COMMAND ----------

display(dbutils.secrets.list(secret_scope))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7: Show that Databricks redacts secret values
# MAGIC
# MAGIC Even if someone tries to print a secret, the notebook shows `[REDACTED]`. We still never do this in project code.

# COMMAND ----------

print("sp-client-id read back as:", dbutils.secrets.get(secret_scope, "sp-client-id"))
