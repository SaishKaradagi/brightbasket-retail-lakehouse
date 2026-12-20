# Databricks notebook source

# MAGIC %md
# MAGIC # 02_adls_access_methods: three legacy ways to reach ADLS (Module 3)
# MAGIC
# MAGIC BrightBasket has two legacy integrations that still use storage keys, SAS tokens and service principals.
# MAGIC This notebook shows each method working from Databricks, with credentials read from the secret scope at run time.
# MAGIC
# MAGIC | Method | Data read |
# MAGIC |---|---|
# MAGIC | Storage account key | `landing/customers/` |
# MAGIC | SAS token (landing, read + list) | `landing/products/` |
# MAGIC | Service principal (OAuth 2.0 client credentials) | `landing/orders/` plus `dbutils.fs` work in `external/_audit/` |
# MAGIC
# MAGIC **Rules followed:** credentials are set at Spark **session** level (`spark.conf.set`), never in the cluster config and never through a mount.
# MAGIC Each method clears the previous one first, and everything is cleared at the end. This is the only notebook allowed to use session credentials.
# MAGIC This needs a **Dedicated** access mode cluster, because Standard mode ignores session-level storage credentials.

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
# MAGIC ### Step 2: Helper that clears every session credential
# MAGIC
# MAGIC All storage settings are scoped to the account host name. `spark.conf.unset` removes a key and does nothing if the key is not set,
# MAGIC so this helper is safe to call at any time. We call it before each method so the methods never mix.

# COMMAND ----------

account_host = f"{storage_account}.dfs.core.windows.net"

session_keys = [
    f"fs.azure.account.key.{account_host}",
    f"fs.azure.account.auth.type.{account_host}",
    f"fs.azure.sas.token.provider.type.{account_host}",
    f"fs.azure.sas.fixed.token.{account_host}",
    f"fs.azure.account.oauth.provider.type.{account_host}",
    f"fs.azure.account.oauth2.client.id.{account_host}",
    f"fs.azure.account.oauth2.client.secret.{account_host}",
    f"fs.azure.account.oauth2.client.endpoint.{account_host}",
]

def clear_session_credentials():
    for key in session_keys:
        spark.conf.unset(key)
    print("All session-level storage credentials cleared")

clear_session_credentials()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Method 1: Storage account key
# MAGIC
# MAGIC ### Step 3: Set the account key from the secret scope
# MAGIC
# MAGIC The account key gives **full control of the whole storage account** (every container, read, write, delete). It is the simplest method and the most dangerous one.

# COMMAND ----------

spark.conf.set(
    f"fs.azure.account.key.{account_host}",
    dbutils.secrets.get(scope=secret_scope, key="sa-access-key")
)
print("Method 1 configured: storage account key")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Read `landing/customers/` with the account key

# COMMAND ----------

df_customers = spark.read.option("header", "true").csv(f"{landing_path}customers/")
print(f"Customers rows read with the account key: {df_customers.count()}")
display(df_customers.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Method 2: SAS token
# MAGIC
# MAGIC ### Step 5: Clear method 1, then configure the SAS token
# MAGIC
# MAGIC Our SAS token is scoped to the **landing container only**, with **Read and List** permissions, HTTPS only, and expires within two days.
# MAGIC `FixedSASTokenProvider` tells the ABFS driver to attach this token to every request.

# COMMAND ----------

clear_session_credentials()

spark.conf.set(f"fs.azure.account.auth.type.{account_host}", "SAS")
spark.conf.set(f"fs.azure.sas.token.provider.type.{account_host}",
               "org.apache.hadoop.fs.azurebfs.sas.FixedSASTokenProvider")
spark.conf.set(f"fs.azure.sas.fixed.token.{account_host}",
               dbutils.secrets.get(scope=secret_scope, key="sas-token"))
print("Method 2 configured: SAS token")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6: Read `landing/products/` with the SAS token

# COMMAND ----------

df_products = spark.read.option("header", "true").csv(f"{landing_path}products/")
print(f"Products rows read with the SAS token: {df_products.count()}")
display(df_products.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7: INTENTIONAL FAILURE DEMO: the SAS token cannot reach another container
# MAGIC
# MAGIC The token was issued for `landing` only, so listing `external` must be refused. The error is caught, so "Run all" continues.
# MAGIC This proves that a SAS token limits scope and permissions, which an account key cannot do.

# COMMAND ----------

try:
    dbutils.fs.ls(external_path)
    print("UNEXPECTED: the SAS token could list the external container")
except Exception as e:
    print("Expected failure: the landing SAS token has no access to the external container")
    print(f"Error (first 150 chars): {str(e)[:150]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Method 3: Service principal (OAuth 2.0 client credentials)
# MAGIC
# MAGIC ### Step 8: Clear method 2, then configure the service principal
# MAGIC
# MAGIC The app registration `sp-brightbasket-<sfx>` has the **Storage Blob Data Contributor** role on the account.
# MAGIC Spark asks Microsoft Entra ID for a token using the client ID and secret, then uses that token for storage calls.
# MAGIC Access is controlled by Azure RBAC, so it can be granted and removed per identity.

# COMMAND ----------

clear_session_credentials()

tenant_id = dbutils.secrets.get(scope=secret_scope, key="tenant-id")

spark.conf.set(f"fs.azure.account.auth.type.{account_host}", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{account_host}",
               "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{account_host}",
               dbutils.secrets.get(scope=secret_scope, key="sp-client-id"))
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{account_host}",
               dbutils.secrets.get(scope=secret_scope, key="sp-client-secret"))
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{account_host}",
               f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")
print("Method 3 configured: service principal (OAuth)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 9: Read `landing/orders/` with the service principal

# COMMAND ----------

df_orders = spark.read.json(f"{landing_path}orders/")
print(f"Order events read with the service principal: {df_orders.count()}")
display(df_orders.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 10: Create the audit folder and write `access_check.txt`
# MAGIC
# MAGIC The service principal has write access, so we use `dbutils.fs` to create `external/_audit/` and write a small text file.
# MAGIC `overwrite=True` keeps the cell safe to rerun.

# COMMAND ----------

from datetime import datetime

dbutils.fs.mkdirs(audit_path)
dbutils.fs.put(
    f"{audit_path}access_check.txt",
    f"BrightBasket access check written by the service principal at {datetime.utcnow().isoformat()} UTC",
    overwrite=True
)
print("access_check.txt written")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 11: Copy a landing file into the audit folder and list it
# MAGIC
# MAGIC `dbutils.fs.cp` copies between containers. The listing below is the Module 3 evidence for `external/_audit/access_check.txt`.

# COMMAND ----------

dbutils.fs.cp(f"{landing_path}carriers/carriers.csv", f"{audit_path}carriers_copy.csv")
display(dbutils.fs.ls(audit_path))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 12: Preview the first bytes of a file
# MAGIC
# MAGIC `dbutils.fs.head` returns the first N bytes as text. It is a quick way to check a file without loading it into Spark.

# COMMAND ----------

print(dbutils.fs.head(f"{audit_path}carriers_copy.csv", 200))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 13: Remove the copy and list again
# MAGIC
# MAGIC Only `access_check.txt` should remain.

# COMMAND ----------

dbutils.fs.rm(f"{audit_path}carriers_copy.csv")
display(dbutils.fs.ls(audit_path))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 14: Clear everything at the end
# MAGIC
# MAGIC After this cell no session credential is left in the Spark session. From notebook 03 onwards all access goes through Unity Catalog.

# COMMAND ----------

clear_session_credentials()
remaining = [k for k in session_keys if spark.conf.get(k, None) is not None]
print(f"Session credential keys still set: {remaining}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Comparison of the access methods
# MAGIC
# MAGIC | Method | What access is granted | Secret we must manage | How rotation works | Where we would allow it |
# MAGIC |---|---|---|---|---|
# MAGIC | Storage account key | Full control of the entire storage account, every container | The account key itself | Regenerate key1 or key2 in the portal, then update every consumer | Never in production; short legacy migrations only |
# MAGIC | SAS token | Only the permissions, container and time window in the token (here: landing, read + list, 2 days) | The token string | Issue a new token before expiry; a leaked token works until it expires unless the account key is rotated | Short-lived sharing with an external partner |
# MAGIC | Service principal (OAuth) | Azure RBAC role on the account, for example Storage Blob Data Contributor | Client secret (plus client ID and tenant ID) | Create a new client secret in Entra ID, update the secret scope, delete the old one | Legacy jobs and tools outside Databricks during migration |
# MAGIC | Unity Catalog with Access Connector | Managed identity with an RBAC role; users get fine-grained grants on external locations, catalogs and tables | No secret at all: Azure manages the identity | Nothing to rotate | **Production default** for every Databricks workload |
