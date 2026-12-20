-- Databricks notebook source

-- MAGIC %md
-- MAGIC # 09_gold_analytics: built-in charts, data profiles and CDC checks (Module 8 and Module 9 evidence)
-- MAGIC
-- MAGIC We explore Gold with Databricks' built-in visualizations before any dashboard is built.
-- MAGIC
-- MAGIC **How to add a chart to a query result:** run the cell, click **+** next to the *Table* tab above the result, choose **Visualization**,
-- MAGIC pick the chart type and the columns listed in the Markdown cell, then **Save**. The chart is stored with the notebook output.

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
-- MAGIC ### Chart 1: Daily revenue by channel (line chart)
-- MAGIC
-- MAGIC Visualization settings: type **Line**, X = `order_date`, Y = `revenue` (Sum), Group by = `channel`.

-- COMMAND ----------

SELECT order_date, channel, revenue
FROM gold.daily_sales_summary
ORDER BY order_date, channel;

-- COMMAND ----------

%sql WITH q AS (SELECT order_date, channel, revenue
FROM gold.daily_sales_summary
ORDER BY order_date, channel) SELECT `order_date`,`channel`,SUM(`revenue`) `column_cd7c6a321214` FROM q GROUP BY `channel`,`order_date`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Chart 2: Revenue and margin by category (bar chart)
-- MAGIC
-- MAGIC Visualization settings: type **Bar**, X = `category`, Y = `revenue` and `margin`.

-- COMMAND ----------

SELECT p.category,
       CAST(SUM(f.revenue) AS DECIMAL(14,2)) AS revenue,
       CAST(SUM(f.margin)  AS DECIMAL(14,2)) AS margin
FROM gold.fact_sales f
JOIN gold.dim_product p ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY revenue DESC;

-- COMMAND ----------

%sql WITH q AS (SELECT p.category,
       CAST(SUM(f.revenue) AS DECIMAL(14,2)) AS revenue,
       CAST(SUM(f.margin)  AS DECIMAL(14,2)) AS margin
FROM gold.fact_sales f
JOIN gold.dim_product p ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY revenue DESC) SELECT `category`,SUM(`revenue`) `column_cd7c6a321379`,`margin` FROM q GROUP BY `category`,`margin`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Chart 3: Revenue share by channel (pie chart)
-- MAGIC
-- MAGIC Visualization settings: type **Pie**, X = `channel`, Y = `revenue`.

-- COMMAND ----------

SELECT channel, CAST(SUM(revenue) AS DECIMAL(14,2)) AS revenue
FROM gold.fact_sales
GROUP BY channel;

-- COMMAND ----------

%sql WITH q AS (SELECT channel, CAST(SUM(revenue) AS DECIMAL(14,2)) AS revenue
FROM gold.fact_sales
GROUP BY channel) SELECT `channel`,SUM(`revenue`) `column_cd7c6a321236` FROM q GROUP BY `channel`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Chart 4: Top 10 customers by revenue (table)
-- MAGIC
-- MAGIC Keep the default **Table** view. This is the fourth required visualization.

-- COMMAND ----------

SELECT c.customer_id,
       c.full_name,
       c.segment,
       COUNT(DISTINCT f.order_id)            AS orders,
       CAST(SUM(f.revenue) AS DECIMAL(14,2)) AS revenue
FROM gold.fact_sales f
JOIN gold.dim_customer c ON f.customer_id = c.customer_id
GROUP BY c.customer_id, c.full_name, c.segment
ORDER BY revenue DESC
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Profile 1: notebook Data Profile
-- MAGIC
-- MAGIC Run the cell, then click **+** next to the result tab and choose **Data Profile**. Databricks computes counts, nulls,
-- MAGIC distinct values and distributions for every column. Save it so it stays in the output.

-- COMMAND ----------

SELECT * FROM gold.fact_sales;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC if hasattr(dbutils, "data") and hasattr(dbutils.data, "summarize"):
-- MAGIC   dbutils.data.summarize(spark.sql(r"""SELECT * FROM gold.fact_sales """))
-- MAGIC else:
-- MAGIC   print("This DBR version does not support data profiles.")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Profile 2: `dbutils.data.summarize`
-- MAGIC
-- MAGIC The same kind of profile, produced by code. Useful in a job or when we want the profile without clicking.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try:
-- MAGIC     dbutils.data.summarize(spark.table("gold.fact_sales"))
-- MAGIC except Exception as e:
-- MAGIC     print(f"dbutils.data.summarize unavailable on this compute ({e}). Showing DataFrame.summary() instead.")
-- MAGIC     display(spark.table("gold.fact_sales").summary())

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Lakeflow pipeline checks (Module 9 deliverable "CDC verification")
-- MAGIC
-- MAGIC Run these after the pipeline `bb_<sfx>_shipments_pipeline` has completed.
-- MAGIC
-- MAGIC ### Step 2: History of SHP-500900 (late-arriving scan)
-- MAGIC
-- MAGIC Its IN_TRANSIT scan arrived a day late with an **older** `sequence_num`. In SCD Type 2 it is placed in the right order in the history,
-- MAGIC and in SCD Type 1 the current state stays DELIVERED. `__START_AT` and `__END_AT` hold the `sequence_num` range of each version.

-- COMMAND ----------

SELECT shipment_id, status, last_scan_city, delivered_ts, __START_AT, __END_AT
FROM silver.shipments_history
WHERE shipment_id = 'SHP-500900'
ORDER BY __START_AT;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 3: Current state of SHP-500900 (SCD Type 1)

-- COMMAND ----------

SELECT * FROM silver.shipments WHERE shipment_id = 'SHP-500900';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 4: History of SHP-500022 (voided label, a DELETE event)
-- MAGIC
-- MAGIC In SCD Type 2 the DELETE closes the last version (`__END_AT` is filled). In SCD Type 1 the row is removed, so the second query returns nothing.

-- COMMAND ----------

SELECT shipment_id, status, __START_AT, __END_AT
FROM silver.shipments_history
WHERE shipment_id = 'SHP-500022'
ORDER BY __START_AT;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 5: SHP-500022 is gone from the current-state table

-- COMMAND ----------

SELECT COUNT(*) AS rows_in_scd1 FROM silver.shipments WHERE shipment_id = 'SHP-500022';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 6: Carrier delivery KPIs

-- COMMAND ----------

SELECT * FROM gold.carrier_delivery_kpis ORDER BY on_time_pct DESC;
