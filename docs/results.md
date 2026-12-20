# Results from the Azure Databricks run

All numbers come from the saved notebook outputs and `11_final_validation`. Runtime: Databricks Runtime 17.3 LTS, single node `Standard_D4ds_v7`, plus serverless for the pipeline.

## Idempotency (the same load run twice)

| Step | First run | Second run |
|------|-----------|------------|
| `COPY INTO` products | 40 rows | 0 rows |
| Auto Loader orders | 1,840 rows | 0 rows |
| Silver orders MERGE | 1,837 inserted | 0 inserted, 0 updated |
| Silver order lines MERGE | 3,065 inserted | 0 inserted |

## Incremental day-2 load

| Metric | Value |
|--------|-------|
| Orders inserted by MERGE | 126 |
| Orders updated (status changes) | 193 |
| Orders in Silver after day 2 | 1,963 |
| Order lines after day 2 | 3,278 |
| Orders quarantined | 5 |

## Final state after day 3 (Lakeflow Job run)

| Table | Rows |
|-------|------|
| `bronze.orders_raw` | 2,375 |
| `bronze.shipments_cdc_raw` | 7,030 |
| `silver.orders` | 2,041 |
| `silver.order_items` | 3,420 |
| `silver.shipments_cdc_clean` | 7,028 |
| `silver.shipments` (SCD Type 1) | 1,862 |
| `silver.shipments_history` (SCD Type 2) | 6,996 |
| `gold.fact_sales` | 3,243 |
| `gold.daily_sales_summary` | 93 |
| `gold.dim_customer` | 250 |
| `gold.dim_product` | 43 |
| `gold.carrier_delivery_kpis` | 5 |

## Gold checks (after day 2)

| Check | Result |
|-------|--------|
| Fact revenue vs summary revenue | 144,948.66 = 144,948.66 |
| Gross margin | 43.1% |
| Average order value | 78.31 |
| Lines with missing cost | 0 |

## Delta Lake features shown

| Feature | Evidence |
|---------|----------|
| Time travel | `ORD-101077` is SHIPPED at the day-1 version and DELIVERED now |
| ACID | An insert where one row breaks the CHECK writes 0 rows and no new version |
| RESTORE | Sandbox: 293 Marketplace rows deleted, then restored to version 0 |
| VACUUM | With 0-hour retention on the sandbox only, time travel to version 1 fails as expected |
| Change Data Feed | Status transitions read from pre- and post-images |
