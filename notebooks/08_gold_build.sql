-- Databricks notebook source

-- MAGIC %md
-- MAGIC # 08_gold_build: Gold dimensional model (Module 8)
-- MAGIC
-- MAGIC Gold is modelled for reporting: a **star schema** with one fact table and two dimensions, plus a daily summary and the status transitions.
-- MAGIC Reports and the dashboard read Gold only.
-- MAGIC
-- MAGIC | Gold table | Grain | Built from |
-- MAGIC |---|---|---|
-- MAGIC | `gold.dim_customer` | One row per customer | `silver.customers` |
-- MAGIC | `gold.dim_product` | One row per product | `silver.products` |
-- MAGIC | `gold.fact_sales` | One row per order line (cancelled and returned orders excluded) | `silver.order_items` + `silver.orders` + `silver.products` |
-- MAGIC | `gold.daily_sales_summary` | One row per date and channel | `gold.fact_sales` |
-- MAGIC | `gold.order_status_transitions` | One row per status transition | Change Data Feed of `silver.orders` |
-- MAGIC
-- MAGIC Every table is rebuilt with `CREATE OR REPLACE TABLE ... AS SELECT` (CTAS), so a rerun **replaces** instead of appending.
-- MAGIC Money columns are `DECIMAL(12,2)`. Cost = quantity x product unit cost; margin = revenue - cost.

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
-- MAGIC ### Step 2: `gold.dim_customer`

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.dim_customer
COMMENT 'Customer dimension: one row per customer'
AS
SELECT customer_id, full_name, email, city, state, segment, loyalty_tier, signup_date
FROM silver.customers;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 3: `gold.dim_product`

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.dim_product
COMMENT 'Product dimension: one row per product'
AS
SELECT product_id, product_name, category, brand, unit_cost, list_price, is_active, launched_on
FROM silver.products;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 4: `gold.fact_sales` at order-line grain
-- MAGIC
-- MAGIC - Each line gets the order's date, customer, channel, payment method, state and status (the keys)
-- MAGIC - `revenue` = line amount, `cost` = quantity x unit cost, `margin` = revenue - cost
-- MAGIC - Orders with status CANCELLED or RETURNED are excluded, because they produce no revenue
-- MAGIC - `LEFT JOIN` to products so a missing product would show as a null cost in the check below instead of silently dropping a line

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.fact_sales
COMMENT 'Sales fact at order-line grain, excluding cancelled and returned orders'
AS
SELECT
    oi.order_id,
    oi.line_no,
    o.order_date,
    o.customer_id,
    oi.product_id,
    o.channel,
    o.payment_method,
    o.shipping_state,
    o.order_status,
    oi.quantity,
    oi.unit_price,
    CAST(oi.line_amount                       AS DECIMAL(12,2)) AS revenue,
    CAST(oi.quantity * p.unit_cost            AS DECIMAL(12,2)) AS cost,
    CAST(oi.line_amount - oi.quantity * p.unit_cost AS DECIMAL(12,2)) AS margin
FROM silver.order_items oi
JOIN silver.orders o
  ON oi.order_id = o.order_id
LEFT JOIN silver.products p
  ON oi.product_id = p.product_id
WHERE o.order_status NOT IN ('CANCELLED', 'RETURNED');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 5: `gold.daily_sales_summary` per date and channel
-- MAGIC
-- MAGIC `avg_order_value` = revenue / distinct orders. This table feeds the revenue trend by channel.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.daily_sales_summary
COMMENT 'Daily sales per channel: orders, units, revenue, margin and average order value'
AS
SELECT
    order_date,
    channel,
    COUNT(DISTINCT order_id)                                       AS orders,
    SUM(quantity)                                                  AS units,
    CAST(SUM(revenue) AS DECIMAL(12,2))                            AS revenue,
    CAST(SUM(margin)  AS DECIMAL(12,2))                            AS margin,
    CAST(SUM(revenue) / COUNT(DISTINCT order_id) AS DECIMAL(12,2)) AS avg_order_value
FROM gold.fact_sales
GROUP BY order_date, channel;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 6: Rebuild `gold.order_status_transitions` from the Change Data Feed
-- MAGIC
-- MAGIC Same logic as notebook 07. It is rebuilt here too, so the daily job keeps it current.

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

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 7: Data checks on Gold
-- MAGIC
-- MAGIC No line without a cost, no cancelled or returned order in the fact, and the summary total equals the fact total.

-- COMMAND ----------

SELECT
  (SELECT COUNT(*) FROM gold.fact_sales WHERE cost IS NULL)                                AS lines_without_cost,
  (SELECT COUNT(*) FROM gold.fact_sales WHERE order_status IN ('CANCELLED', 'RETURNED'))   AS excluded_status_rows,
  (SELECT SUM(revenue) FROM gold.fact_sales)                                               AS fact_revenue,
  (SELECT SUM(revenue) FROM gold.daily_sales_summary)                                      AS summary_revenue;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Step 8: Headline KPIs from Gold
-- MAGIC
-- MAGIC Total revenue, gross margin %, orders and average order value, as defined in the brief.

-- COMMAND ----------

SELECT
  CAST(SUM(revenue) AS DECIMAL(14,2))                                   AS total_revenue,
  CAST(SUM(margin)  AS DECIMAL(14,2))                                   AS total_margin,
  ROUND(100 * SUM(margin) / SUM(revenue), 1)                            AS gross_margin_pct,
  COUNT(DISTINCT order_id)                                              AS orders,
  SUM(quantity)                                                         AS units_sold,
  CAST(SUM(revenue) / COUNT(DISTINCT order_id) AS DECIMAL(12,2))        AS avg_order_value
FROM gold.fact_sales;
