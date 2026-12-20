<div align="center">

# 🛒 BrightBasket Retail Lakehouse

**An end-to-end Medallion lakehouse on Azure Databricks that turns five messy retail sources into trusted sales and delivery KPIs, and gives the same answer every time it runs.**

![Azure Databricks](https://img.shields.io/badge/Azure%20Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Spark SQL](https://img.shields.io/badge/Spark%20SQL-4479A1?logo=databricks&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-1B3139)
![Lakeflow](https://img.shields.io/badge/Lakeflow%20Pipelines%20%26%20Jobs-1B3139)
![ADLS Gen2](https://img.shields.io/badge/ADLS%20Gen2-0078D4?logo=microsoftazure&logoColor=white)

[Architecture](#architecture) · [Highlights](#engineering-highlights) · [Results](#results) · [Run it](#how-to-run) · [Design decisions](docs/design_decisions.md)

</div>

---

## The problem

BrightBasket is an online grocery and home goods retailer that sells through its website, mobile app and a marketplace. Its data arrives from five systems, each in its own shape and on its own schedule:

| Source            | Format     | Arrives as                                             |
| ----------------- | ---------- | ------------------------------------------------------ |
| CRM customers     | CSV        | Full daily snapshot, with duplicates and untidy text   |
| Product catalog   | CSV        | New files over time                                    |
| Carrier reference | CSV        | Small, rarely changes                                  |
| Order events      | JSON       | Continuous feed with repeats and out-of-order updates  |
| Shipment events   | JSON (CDC) | Inserts, updates, deletes and late scans from carriers |

The business wanted two things: **daily sales and margin by channel**, and **on-time delivery by carrier**. Both had to be correct after reruns, late data and bad records.

## At a glance

|                                               |                                             |
| --------------------------------------------- | ------------------------------------------- |
| **5** source systems                          | **3** layers: Bronze, Silver, Gold          |
| **7,030** shipment CDC events processed       | **0** duplicate rows after reruns           |
| **144,948.66** revenue reconciled across Gold | **0** difference between fact and summary   |
| **6-task** Lakeflow Job                       | **2-page** AI/BI dashboard                  |
| **0** secrets in code                         | **SCD Type 1 and Type 2** from one CDC feed |

## Architecture

![BrightBasket architecture](docs/images/architecture.png)

Files land in an ADLS Gen2 `landing` container. Unity Catalog reaches storage through an Access Connector managed identity, so nobody handles a storage key. Each layer lives in its own schema under the `bb_sangamesh` catalog:

- **Bronze**: data as delivered, plus source file and ingestion time. No business rules.
- **Silver**: typed, cleaned, deduplicated, one row per key. Bad orders go to a quarantine table with a reason.
- **Gold**: a star schema for reporting, plus a carrier KPI materialized view.

### Daily orchestration

```mermaid
flowchart LR
    A[land_new_files] --> B[bronze_batch_sql]
    A --> C[bronze_orders_autoloader]
    B --> D[silver_transform]
    C --> D
    D --> E[shipments_pipeline<br/>Lakeflow Declarative Pipeline]
    D --> F[gold_build]
```

Both Bronze tasks run in parallel. Silver waits for both. The CDC pipeline and the Gold build then run in parallel. Bronze passes the number of new order rows to Silver as a **task value**.

## What each layer does

| Layer  | Object                                      | Technique                                                                              |
| ------ | ------------------------------------------- | -------------------------------------------------------------------------------------- |
| Bronze | `carriers_csv_ext`                          | External CSV table over the raw folder, no copy                                        |
| Bronze | `carriers_parquet_ext`                      | External Parquet via CTAS from `read_files`                                            |
| Bronze | `customers_raw`                             | `CREATE OR REPLACE TABLE ... AS SELECT` (full snapshot)                                |
| Bronze | `products_raw`                              | `COPY INTO` (each file loaded exactly once)                                            |
| Bronze | `orders_raw`                                | **Auto Loader** with schema hints and `availableNow`                                   |
| Bronze | `shipments_cdc_raw`                         | Streaming table (`STREAM read_files`) inside the pipeline                              |
| Silver | `customers`, `products`, `carriers`         | Cleaned and typed, one row per key                                                     |
| Silver | `orders`                                    | Python **MERGE**, newer-only updates, **Change Data Feed**, `CHECK (order_total >= 0)` |
| Silver | `order_items`                               | External Delta table, insert-only SQL MERGE                                            |
| Silver | `orders_quarantine`                         | Rejected orders with the reason                                                        |
| Silver | `shipments` / `shipments_history`           | **AUTO CDC** into **SCD Type 1** and **SCD Type 2**                                    |
| Gold   | `fact_sales`, `dim_customer`, `dim_product` | Star schema at order-line grain                                                        |
| Gold   | `daily_sales_summary`                       | Orders, units, revenue, margin, AOV per day and channel                                |
| Gold   | `order_status_transitions`                  | Built from the Change Data Feed of `silver.orders`                                     |
| Gold   | `carrier_delivery_kpis`                     | Materialized view: on-time %, average transit days                                     |

### Gold data model

![Gold star schema](docs/images/gold_data_model.png)

## Engineering highlights

### 1. Rerun-safe incremental loads

Every load can run twice with no change to the data. COPY INTO and Auto Loader track the files they have already read. The orders MERGE removes duplicates first, then updates a row only when the incoming event is newer:

```python
(orders_target.alias("t")
    .merge(orders_source.alias("s"), "t.order_id = s.order_id")
    .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
    .whenNotMatchedInsertAll()
    .execute())
```

Second run: **0 inserted, 0 updated**.

### 2. CDC with late and deleted events

Carriers send scans late and void labels. `AUTO CDC` orders events by `sequence_num`, not by arrival time, so a late IN_TRANSIT scan can never overwrite DELIVERED. The same feed builds the current state and the full history:

```sql
CREATE FLOW shipments_scd2_flow AS AUTO CDC INTO silver.shipments_history
FROM STREAM(silver.shipments_cdc_clean)
KEYS (shipment_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY sequence_num
COLUMNS * EXCEPT (operation, sequence_num)
STORED AS SCD TYPE 2;
```

### 3. Data quality as code

Pipeline expectations drop shipments with no ID and count unknown statuses. Orders that fail validation are quarantined, not lost. The table itself rejects negative totals. See [docs/data_quality.md](docs/data_quality.md) for every rule.

### 4. Delta Lake features, proven on real data

Time travel, ACID rollback on a failed insert, RESTORE, VACUUM, Change Data Feed and OPTIMIZE with Z-ORDER are all shown in [`07_delta_lake_operations`](notebooks/07_delta_lake_operations.sql). Cells that are meant to fail are labelled and wrapped, so **Run all** never stops.

### 5. Security and cost

- Credentials only in a Databricks secret scope backed by Key Vault. Unity Catalog uses a managed identity.
- The older access methods (account key, SAS token, service principal) are shown side by side in [`02_adls_access_methods`](notebooks/02_adls_access_methods.py) for comparison, each reading from the secret scope.
- A [storage lifecycle policy](infra/storage_lifecycle_policy.json) moves event files to Cool after 30 days, Archive after 90, and deletes them after 365.
- Single-node dev cluster with 20-minute auto-termination; serverless for the pipeline.

## Results

| Check                                | Result                             |
| ------------------------------------ | ---------------------------------- |
| COPY INTO / Auto Loader rerun        | 0 new rows                         |
| Silver MERGE rerun                   | 0 inserted, 0 updated              |
| Day-2 incremental MERGE              | 126 new orders, 193 status updates |
| CDC expectations                     | 2 rows dropped, 3 warnings         |
| Late scans ignored for current state | 6                                  |
| Voided labels applied as deletes     | 32                                 |
| Fact revenue vs daily summary        | 144,948.66 = 144,948.66            |
| Gross margin                         | 43.1%                              |

Full numbers per table are in [docs/results.md](docs/results.md).

### Dashboard

The [AI/BI dashboard](dashboards/brightbasket_sales_delivery.lvdash.json) has two pages, **Sales overview** and **Delivery performance**, both built on the Gold tables.

![Sales overview](docs/images/dashboard_sales_overview.png)

![Delivery performance](docs/images/dashboard_delivery_performance.png)

## Repository layout

```
brightbasket-retail-lakehouse/
├── notebooks/                 Databricks notebooks in source format, run in order
│   ├── 00_config.py             names, paths and the personal suffix
│   ├── 01_secrets_setup.py      secret scope checks
│   ├── 02_adls_access_methods.py
│   ├── 03_unity_catalog_setup.sql
│   ├── 04_bronze_batch_ingestion.sql
│   ├── 05_bronze_orders_autoloader.py
│   ├── 06_silver_transformations.py
│   ├── 07_delta_lake_operations.sql
│   ├── 08_gold_build.sql
│   ├── 09_gold_analytics.sql
│   └── 11_final_validation.sql
├── pipelines/
│   └── shipments_pipeline.sql   Lakeflow Declarative Pipeline (CDC, SCD 1 and 2)
├── dashboards/                AI/BI dashboard definition
├── resources/                 Asset Bundle definitions for the job and pipeline
├── infra/                     cluster spec and storage lifecycle policy
├── docs/                      design decisions, data quality, results, diagrams
├── scripts/                   local replay of the Gold figures and dashboard preview
├── data/                      where the source files live (not committed)
└── databricks.yml             Databricks Asset Bundle entry point
```

## How to run

**Prerequisites:** an Azure subscription, a Premium Azure Databricks workspace with Unity Catalog, an ADLS Gen2 account with hierarchical namespace, an Access Connector, and a Key Vault-backed secret scope.

1. **Storage**: create the `landing`, `managed` and `external` containers and upload the source files to `landing/`.
2. **Identity**: give the Access Connector the _Storage Blob Data Contributor_ role on the account.
3. **Import**: clone this repo into a Databricks Git folder (Workspace > Create > Git folder).
4. **Config**: set your suffix and storage account name in [`00_config.py`](notebooks/00_config.py).
5. **Run in order**: `01` to `06`, then `07` and `08`.
6. **Pipeline**: create a Lakeflow pipeline from `pipelines/shipments_pipeline.sql` with the configuration key `landing_path`.
7. **Job**: create the 6-task job shown above, or deploy it with the bundle:

```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev
```

> The Asset Bundle files mirror the job and pipeline that were built in the workspace UI. They have not yet been deployed from the CLI. The `land_new_files` task needs the arrival simulator notebook, which is not part of this repo.

## What I would add next

- Unit tests for the Silver transforms with `pytest` and a small local Spark session.
- A GitHub Actions workflow that runs `databricks bundle validate` on every pull request.
- Liquid clustering instead of Z-ORDER on the larger tables.
- Alerts on the pipeline expectation metrics.

## Acknowledgements

Built during the V4C Databricks enablement program. The business scenario and synthetic data come from the program brief; the design, code, pipeline, job and dashboard are my own work.

## Author

**Sangamesh Karadagi**: Associate Data Engineer  
GitHub: [@SaishKaradagi](https://github.com/SaishKaradagi)
