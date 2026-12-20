-- Databricks notebook source

-- MAGIC %md
-- MAGIC # 07_delta_lake_operations: history, time travel, ACID, RESTORE, CDF, OPTIMIZE, VACUUM (Module 7)
-- MAGIC
-- MAGIC Run this **after the day-2 run** of notebook 06, so `silver.orders` has a day-1 and a day-2 MERGE.
-- MAGIC
-- MAGIC | Task | Feature | Business question it answers |
-- MAGIC |---|---|---|
-- MAGIC | 1 | `DESCRIBE HISTORY` | Which writes happened, when, and how many rows changed? |
-- MAGIC | 2 | Time travel `VERSION AS OF` | What did the table look like after day 1? |
-- MAGIC | 3 | ACID transactions | Can a half-failed write leave partial data? (No) |
-- MAGIC | 4 | `RESTORE` | How do we undo a bad write? |
-- MAGIC | 5 | Change Data Feed | Which rows changed and how (status transitions)? |
-- MAGIC | 6 | `OPTIMIZE ... ZORDER BY` | Fewer, larger files and better data skipping for BI queries |
-- MAGIC | 7 | `VACUUM` | Control storage cost, and understand what it costs time travel |
-- MAGIC
-- MAGIC Cells marked **INTENTIONAL FAILURE DEMO** wrap the failing statement in `try/except`, so "Run all" never stops on them.
-- MAGIC Short retention for VACUUM is used **only** on the sandbox table.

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
-- MAGIC ## Task 1: Versioning
-- MAGIC
-- MAGIC ### Step 2: Full history of `silver.orders`
-- MAGIC
-- MAGIC Every write is a new table version. `operationMetrics` holds the row counts of each write.

-- COMMAND ----------

DESCRIBE HISTORY silver.orders;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 3: Find the day-1 and day-2 MERGE versions programmatically
-- MAGIC
-- MAGIC We keep only MERGE commits that inserted or updated at least one row (reruns that changed nothing are skipped),
-- MAGIC sorted by version. The first is day 1, the second is day 2. No version number is typed by hand.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC history = spark.sql("DESCRIBE HISTORY silver.orders")
-- MAGIC
-- MAGIC effective_merges = (history
-- MAGIC     .filter("operation = 'MERGE'")
-- MAGIC     .withColumn("rows_inserted", F.col("operationMetrics")["numTargetRowsInserted"].cast("long"))
-- MAGIC     .withColumn("rows_updated",  F.col("operationMetrics")["numTargetRowsUpdated"].cast("long"))
-- MAGIC     .filter("rows_inserted > 0 OR rows_updated > 0")
-- MAGIC     .orderBy("version")
-- MAGIC     .select("version", "timestamp", "rows_inserted", "rows_updated"))
-- MAGIC
-- MAGIC display(effective_merges)
-- MAGIC
-- MAGIC merge_versions = [row["version"] for row in effective_merges.collect()]
-- MAGIC if len(merge_versions) < 2:
-- MAGIC     raise Exception("Fewer than two effective MERGE versions: run the day-2 simulation in notebook 06 first")
-- MAGIC
-- MAGIC day1_version, day2_version = merge_versions[0], merge_versions[1]
-- MAGIC current_version = history.agg(F.max("version")).first()[0]
-- MAGIC print(f"Day-1 MERGE version: {day1_version} | Day-2 MERGE version: {day2_version} | current version: {current_version}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 2: Time travel
-- MAGIC
-- MAGIC ### Step 4: Order status distribution at the day-1 version vs now
-- MAGIC
-- MAGIC `VERSION AS OF` reads the table exactly as it was after that commit. More orders are DELIVERED now than after day 1.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(spark.sql(f"""
-- MAGIC     WITH day1 AS (
-- MAGIC         SELECT order_status, COUNT(*) AS orders_day1
-- MAGIC         FROM silver.orders VERSION AS OF {day1_version}
-- MAGIC         GROUP BY order_status
-- MAGIC     ),
-- MAGIC     now AS (
-- MAGIC         SELECT order_status, COUNT(*) AS orders_current
-- MAGIC         FROM silver.orders
-- MAGIC         GROUP BY order_status
-- MAGIC     )
-- MAGIC     SELECT COALESCE(d.order_status, n.order_status) AS order_status,
-- MAGIC            COALESCE(d.orders_day1, 0)               AS orders_day1,
-- MAGIC            COALESCE(n.orders_current, 0)            AS orders_current
-- MAGIC     FROM day1 d FULL OUTER JOIN now n ON d.order_status = n.order_status
-- MAGIC     ORDER BY order_status
-- MAGIC """))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 5: Order ORD-101077 at the day-1 version and now
-- MAGIC
-- MAGIC It was SHIPPED after day 1 and became DELIVERED on day 2; `updated_at` moved forward with it.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(spark.sql(f"""
-- MAGIC     SELECT 'day-1 version {day1_version}' AS as_of, order_id, order_status, updated_at, order_total
-- MAGIC     FROM silver.orders VERSION AS OF {day1_version}
-- MAGIC     WHERE order_id = 'ORD-101077'
-- MAGIC     UNION ALL
-- MAGIC     SELECT 'current version {current_version}', order_id, order_status, updated_at, order_total
-- MAGIC     FROM silver.orders
-- MAGIC     WHERE order_id = 'ORD-101077'
-- MAGIC """))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 3: ACID
-- MAGIC
-- MAGIC ### Step 6: Remember the current version before the test

-- COMMAND ----------

-- MAGIC %python
-- MAGIC version_before_insert = spark.sql("DESCRIBE HISTORY silver.orders LIMIT 1").first()["version"]
-- MAGIC print(f"Latest version before the INSERT: {version_before_insert}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 7: INTENTIONAL FAILURE DEMO: one INSERT of two orders, the second breaks the CHECK constraint
-- MAGIC
-- MAGIC `ORD-ACID-001` is valid; `ORD-ACID-002` has `order_total = -5.00`, which violates `order_total >= 0`.
-- MAGIC A Delta write is one transaction: the whole INSERT is rejected.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try:
-- MAGIC     spark.sql("""
-- MAGIC         INSERT INTO silver.orders VALUES
-- MAGIC         ('ORD-ACID-001', 'C-00001', TIMESTAMP'2026-11-01 10:00:00', DATE'2026-11-01', 'PLACED', 'Web', 'Card',
-- MAGIC          'Austin', 'TX', 1, 1, 10.00, TIMESTAMP'2026-11-01 10:00:00', 'acid_test'),
-- MAGIC         ('ORD-ACID-002', 'C-00002', TIMESTAMP'2026-11-01 10:05:00', DATE'2026-11-01', 'PLACED', 'Web', 'Card',
-- MAGIC          'Austin', 'TX', 1, 1, -5.00, TIMESTAMP'2026-11-01 10:05:00', 'acid_test')
-- MAGIC     """)
-- MAGIC     print("UNEXPECTED: the INSERT succeeded")
-- MAGIC except Exception as e:
-- MAGIC     print("Expected failure: CHECK constraint order_total_non_negative rejected the INSERT")
-- MAGIC     print(f"Error (first 200 chars): {str(e)[:200]}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 8: Prove that neither row was written and no version was committed

-- COMMAND ----------

-- MAGIC %python
-- MAGIC acid_rows = spark.sql("SELECT COUNT(*) AS c FROM silver.orders WHERE order_id LIKE 'ORD-ACID-%'").first()["c"]
-- MAGIC version_after_insert = spark.sql("DESCRIBE HISTORY silver.orders LIMIT 1").first()["version"]
-- MAGIC print(f"Rows with order_id ORD-ACID-*: {acid_rows} (expected 0)")
-- MAGIC print(f"Latest version before: {version_before_insert} | after: {version_after_insert} (expected equal)")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 9: Inspect a commit file in the transaction log of `silver.order_items`
-- MAGIC
-- MAGIC The `_delta_log` folder holds one JSON file per commit. Each commit lists the files it added (`add`) and removed (`remove`)
-- MAGIC plus a `commitInfo`. Readers only see files listed in committed JSON, which is how Delta gives atomic writes.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC log_files = [f for f in dbutils.fs.ls(f"{order_items_path}_delta_log/") if f.name.endswith(".json")]
-- MAGIC display(log_files)
-- MAGIC
-- MAGIC latest_commit = sorted(log_files, key=lambda f: f.name)[-1]
-- MAGIC print(f"Latest commit file: {latest_commit.name}")
-- MAGIC print(dbutils.fs.head(latest_commit.path, 1500))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 4: RESTORE
-- MAGIC
-- MAGIC ### Step 10: Create the external sandbox copy `silver.orders_sandbox`
-- MAGIC
-- MAGIC Fresh each run: drop the table, delete its folder, and create it again with CTAS at `external/sandbox/orders_sandbox/`.
-- MAGIC Version 0 is therefore always the clean copy.
-- MAGIC Deletion vectors are switched off on this table so a DELETE rewrites the data files (copy-on-write). That makes the VACUUM demo in Task 7 easy to see.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql("DROP TABLE IF EXISTS silver.orders_sandbox")
-- MAGIC dbutils.fs.rm(sandbox_path, True)
-- MAGIC
-- MAGIC spark.sql(f"""
-- MAGIC     CREATE TABLE silver.orders_sandbox
-- MAGIC     USING DELTA
-- MAGIC     LOCATION '{sandbox_path}'
-- MAGIC     COMMENT 'External sandbox copy of silver.orders for RESTORE and VACUUM demonstrations'
-- MAGIC     TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')
-- MAGIC     AS SELECT * FROM silver.orders
-- MAGIC """)
-- MAGIC display(spark.sql("SELECT channel, COUNT(*) AS orders FROM silver.orders_sandbox GROUP BY channel ORDER BY channel"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 11: Simulated accident: delete all Marketplace orders

-- COMMAND ----------

DELETE FROM silver.orders_sandbox WHERE channel = 'Marketplace';

SELECT channel, COUNT(*) AS orders FROM silver.orders_sandbox GROUP BY channel ORDER BY channel;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 12: History of the sandbox shows the DELETE as version 1

-- COMMAND ----------

DESCRIBE HISTORY silver.orders_sandbox;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 13: RESTORE to version 0
-- MAGIC
-- MAGIC `RESTORE` is a write: it creates a new version whose content equals version 0. History is kept, so the accident stays visible in the audit trail.

-- COMMAND ----------

RESTORE TABLE silver.orders_sandbox TO VERSION AS OF 0;

SELECT channel, COUNT(*) AS orders FROM silver.orders_sandbox GROUP BY channel ORDER BY channel;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 5: Change Data Feed
-- MAGIC
-- MAGIC ### Step 14: Summary of change types recorded on `silver.orders` since creation
-- MAGIC
-- MAGIC `table_changes` returns one row per changed row with `_change_type`: `insert`, `update_preimage` (before) and `update_postimage` (after).

-- COMMAND ----------

SELECT _commit_version, _change_type, COUNT(*) AS rows_changed
FROM table_changes('silver.orders', 0)
GROUP BY _commit_version, _change_type
ORDER BY _commit_version, _change_type;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 15: Read the same feed once with the DataFrame reader
-- MAGIC
-- MAGIC `readChangeFeed = true` with `startingVersion = 0` gives the same rows as `table_changes`.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC cdf_df = (spark.read
-- MAGIC           .option("readChangeFeed", "true")
-- MAGIC           .option("startingVersion", 0)
-- MAGIC           .table("silver.orders"))
-- MAGIC
-- MAGIC display(cdf_df.groupBy("_change_type").count().orderBy("_change_type"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 16: Build `gold.order_status_transitions` from the update images
-- MAGIC
-- MAGIC For every update, the pre-image has the old status and the post-image the new one. We pair them on `order_id` and
-- MAGIC `_commit_version`, keep the pairs where the status really changed, and count each `from_status -> to_status`.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.order_status_transitions
COMMENT 'Order status changes captured between loads, built from the Change Data Feed of silver.orders'
AS
WITH changes AS (
    SELECT order_id, order_status, _change_type, _commit_version, _commit_timestamp
    FROM table_changes('silver.orders', 0)
    WHERE _change_type IN ('update_preimage', 'update_postimage')
),
pre  AS (SELECT * FROM changes WHERE _change_type = 'update_preimage'),
post AS (SELECT * FROM changes WHERE _change_type = 'update_postimage')
SELECT pre.order_status            AS from_status,
       post.order_status           AS to_status,
       COUNT(*)                    AS transitions,
       MAX(post._commit_timestamp) AS last_seen
FROM pre
JOIN post
  ON pre.order_id        = post.order_id
 AND pre._commit_version = post._commit_version
WHERE pre.order_status <> post.order_status
GROUP BY pre.order_status, post.order_status;

SELECT * FROM gold.order_status_transitions ORDER BY transitions DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 6: OPTIMIZE and ZORDER BY
-- MAGIC
-- MAGIC ### Step 17: File counts before OPTIMIZE
-- MAGIC
-- MAGIC Every MERGE writes new small files. `DESCRIBE DETAIL` gives `numFiles` for the current version.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC def file_count(table_name):
-- MAGIC     return spark.sql(f"DESCRIBE DETAIL {table_name}").first()["numFiles"]
-- MAGIC
-- MAGIC files_before = {t: file_count(t) for t in ["silver.order_items", "silver.orders"]}
-- MAGIC print(f"Files before OPTIMIZE: {files_before}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 18: Compact and cluster
-- MAGIC
-- MAGIC `OPTIMIZE` rewrites small files into larger ones. `ZORDER BY` sorts the data so rows with close values sit in the same files,
-- MAGIC which lets queries that filter on `product_id` (lines) or `customer_id` (orders) skip most files.
-- MAGIC OPTIMIZE does not change data, so it creates no Change Data Feed rows.

-- COMMAND ----------

OPTIMIZE silver.order_items ZORDER BY (product_id);
OPTIMIZE silver.orders ZORDER BY (customer_id);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 19: File counts after OPTIMIZE

-- COMMAND ----------

-- MAGIC %python
-- MAGIC files_after = {t: file_count(t) for t in ["silver.order_items", "silver.orders"]}
-- MAGIC comparison = [(t, files_before[t], files_after[t]) for t in files_before]
-- MAGIC display(spark.createDataFrame(comparison, "table_name STRING, files_before LONG, files_after LONG"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Task 7: VACUUM
-- MAGIC
-- MAGIC ### Step 20: Dry run on `silver.order_items` with the default retention (7 days)
-- MAGIC
-- MAGIC `DRY RUN` lists the files VACUUM would delete, without deleting anything. Files replaced by OPTIMIZE are still inside the 7-day window, so the list is usually empty today.

-- COMMAND ----------

VACUUM silver.order_items DRY RUN;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 21: Sandbox only: turn off the retention safety check and VACUUM with zero retention
-- MAGIC
-- MAGIC Delta normally refuses retention under 7 days, because it would delete files that time travel and running readers still need.
-- MAGIC We turn the check off for this session **only to demonstrate the risk on the sandbox table**.

-- COMMAND ----------

SET spark.databricks.delta.retentionDurationCheck.enabled = false;

VACUUM silver.orders_sandbox RETAIN 0 HOURS;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 22: INTENTIONAL FAILURE DEMO: time travel to the deleted version is now broken
-- MAGIC
-- MAGIC Version 1 (after the DELETE) needed files that are no longer part of the current table. VACUUM removed them, so reading version 1 fails.
-- MAGIC The current version still works.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try:
-- MAGIC     # SUM forces a real scan of the data files. A plain COUNT(*) can be answered from the
-- MAGIC     # row counts stored in the Delta log, without opening any file, so it would not show the failure.
-- MAGIC     spark.sql("SELECT SUM(order_total) FROM silver.orders_sandbox VERSION AS OF 1").collect()
-- MAGIC     print("UNEXPECTED: version 1 can still be read")
-- MAGIC except Exception as e:
-- MAGIC     print("Expected failure: the files of version 1 were removed by VACUUM RETAIN 0 HOURS")
-- MAGIC     print(f"Error (first 200 chars): {str(e)[:200]}")
-- MAGIC
-- MAGIC print(f"Current sandbox rows still readable: {spark.table('silver.orders_sandbox').count()}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 23: Restore the retention safety check
-- MAGIC
-- MAGIC From here on Delta again refuses any retention shorter than 7 days.

-- COMMAND ----------

SET spark.databricks.delta.retentionDurationCheck.enabled = true;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### When to use time travel and when to use the Change Data Feed
-- MAGIC
-- MAGIC | | Time travel | Change Data Feed |
-- MAGIC |---|---|---|
-- MAGIC | Answers | What did the whole table look like at version N or time T? | Which rows changed between versions, and how (insert, update before/after, delete)? |
-- MAGIC | Typical use | Audits, reproducing a report, comparing snapshots, recovering with RESTORE | Incremental downstream loads, status transition analysis, syncing other systems |
-- MAGIC | Depends on | Old data files still present (VACUUM retention) and log retention | CDF enabled before the change happened; change files kept within retention |
