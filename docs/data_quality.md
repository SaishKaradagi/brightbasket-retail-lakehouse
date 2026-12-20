# Data quality: issues found and how each is handled

The source data was deliberately messy. Every issue below is handled in code, and every rule is visible in the notebooks or the pipeline.

| Source | Issue | Where it is handled | How |
|--------|-------|---------------------|-----|
| CRM customers | Duplicate customer rows (254 rows for 250 customers) | `06_silver_transformations` | `row_number()` per `customer_id`, newest first |
| CRM customers | Extra spaces, mixed case names, mixed case emails | `06_silver_transformations` | `trim`, `initcap`, `lower` |
| CRM customers | Flagged rows kept visible for review | `04_bronze_batch_ingestion` | Temporary view `v_customers_quality_flags` (21 rows) |
| Order events | The same order sent more than once | `06_silver_transformations` | Keep the newest event per `order_id` before MERGE |
| Order events | Out-of-order updates | `06_silver_transformations` | MERGE updates only when `s.updated_at > t.updated_at` |
| Order events | Missing `customer_id`, unknown status, quantity of 0 or less | `06_silver_transformations` | Routed to `silver.orders_quarantine` with the reason (5 orders) |
| Order events | Negative totals | `silver.orders` table | `CHECK (order_total >= 0)` |
| Product catalog | New catalog files arrive over time | `04_bronze_batch_ingestion` | `COPY INTO` loads each file once; Silver keeps the latest load per product |
| Shipment CDC | Rows with no `shipment_id` | `pipelines/shipments_pipeline.sql` | Expectation `shipment_id_present ... ON VIOLATION DROP ROW` (2 rows dropped) |
| Shipment CDC | Unknown status values | `pipelines/shipments_pipeline.sql` | Expectation `known_status` with no action: kept and counted (3 warnings) |
| Shipment CDC | Late IN_TRANSIT scans after DELIVERED | `pipelines/shipments_pipeline.sql` | `SEQUENCE BY sequence_num` (6 late scans ignored for current state) |
| Shipment CDC | Voided shipping labels | `pipelines/shipments_pipeline.sql` | `APPLY AS DELETE WHEN operation = 'DELETE'` (32 delete events) |

## Reconciliation checks

- Gold `fact_sales` revenue equals `daily_sales_summary` revenue: **144,948.66 vs 144,948.66, difference 0**.
- No fact line without a product cost.
- No cancelled or returned order in the fact table.
- Rerunning COPY INTO, Auto Loader and the Silver MERGE changes **0 rows**.
