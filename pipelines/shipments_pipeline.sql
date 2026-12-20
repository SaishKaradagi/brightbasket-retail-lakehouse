-- # shipments_pipeline: Lakeflow Spark Declarative Pipeline with CDC (Module 9)
--
-- Pipeline name: `bb_<sfx>_shipments_pipeline`. This is a **pipeline source**, not a notebook to run on the cluster.
-- Attach it to the pipeline and press **Start**. The pipeline works out the order of the five datasets itself (it builds a graph from the references).
--
-- Pipeline settings this file expects:
-- - Default catalog: `bb_<sfx>`; default schema: `bronze`
-- - Configuration key `landing_path` = `abfss://landing@stbb<sfx>dl.dfs.core.windows.net/` (read below as `${landing_path}`)
-- - Serverless compute if available; otherwise classic with one worker
--
-- | Dataset | Kind | Purpose |
-- |---|---|---|
-- | `bronze.shipments_cdc_raw` | Streaming table | Incremental ingestion of the CDC JSON files, with source file and ingestion time |
-- | `silver.shipments_cdc_clean` | Streaming table + expectations | Typed columns; bad events dropped or flagged |
-- | `silver.shipments` | Streaming table, SCD Type 1 (AUTO CDC) | Current state per shipment; DELETE removes the shipment |
-- | `silver.shipments_history` | Streaming table, SCD Type 2 (AUTO CDC) | Full history per shipment |
-- | `gold.carrier_delivery_kpis` | Materialized view | On-time % and transit days per carrier |

-- ### Dataset 1: `bronze.shipments_cdc_raw`
--
-- `STREAM read_files` uses Auto Loader inside the pipeline: each update reads only files it has not seen yet, and the pipeline manages the checkpoint.
-- `_metadata.file_path` gives the source file; `current_timestamp()` the ingestion time. No business rules in Bronze.
CREATE OR REFRESH STREAMING TABLE bronze.shipments_cdc_raw
COMMENT 'Shipment CDC events from the carrier integration hub, as delivered, with source file and ingestion time'
AS
SELECT *,
       _metadata.file_path AS source_file,
       current_timestamp() AS ingested_at
FROM STREAM read_files(
  '${landing_path}shipments_cdc/',
  format => 'json',
  schemaHints => 'sequence_num BIGINT'
);

-- ### Dataset 2: `silver.shipments_cdc_clean` with expectations
--
-- - `shipment_id_present`: an event without a key cannot be applied to any shipment, so the row is **dropped**
-- - `valid_operation`: only INSERT, UPDATE and DELETE make sense for CDC, so other values are **dropped**
-- - `known_status`: an unknown status such as SCAN_ERROR is kept but **counted as a warning** in the data quality metrics
--
-- Columns are cast to their real types here.
CREATE OR REFRESH STREAMING TABLE silver.shipments_cdc_clean (
  CONSTRAINT shipment_id_present EXPECT (shipment_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_operation     EXPECT (operation IN ('INSERT', 'UPDATE', 'DELETE')) ON VIOLATION DROP ROW,
  CONSTRAINT known_status        EXPECT (status IN ('LABEL_CREATED', 'IN_TRANSIT', 'OUT_FOR_DELIVERY', 'DELIVERED', 'VOIDED'))
)
COMMENT 'Typed shipment CDC events with data quality expectations'
AS
SELECT
  shipment_id,
  order_id,
  carrier_id,
  warehouse_code,
  status,
  CAST(shipped_ts    AS TIMESTAMP) AS shipped_ts,
  CAST(promised_date AS DATE)      AS promised_date,
  CAST(delivered_ts  AS TIMESTAMP) AS delivered_ts,
  last_scan_city,
  operation,
  CAST(sequence_num  AS BIGINT)    AS sequence_num,
  CAST(event_ts      AS TIMESTAMP) AS event_ts,
  source_file,
  ingested_at
FROM STREAM(bronze.shipments_cdc_raw);

-- ### Dataset 3: `silver.shipments`, current state (SCD Type 1)
--
-- `AUTO CDC` applies the change events for us:
-- - `KEYS (shipment_id)`: which row an event belongs to
-- - `SEQUENCE BY sequence_num`: the event with the highest number wins. A **late** event carries an **older** number, so it can never overwrite a newer state
-- - `APPLY AS DELETE WHEN operation = 'DELETE'`: a voided label removes the shipment
-- - `COLUMNS * EXCEPT (operation, sequence_num)`: the CDC metadata does not appear in the target
CREATE OR REFRESH STREAMING TABLE silver.shipments
COMMENT 'Current state per shipment (SCD Type 1); voided labels removed';

CREATE FLOW shipments_scd1_flow AS AUTO CDC INTO silver.shipments
FROM STREAM(silver.shipments_cdc_clean)
KEYS (shipment_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY sequence_num
COLUMNS * EXCEPT (operation, sequence_num)
STORED AS SCD TYPE 1;

-- ### Dataset 4: `silver.shipments_history`, full history (SCD Type 2)
--
-- Same keys, ordering and delete handling. Each change becomes a new row with `__START_AT` and `__END_AT`
-- (sequence numbers). The current version has `__END_AT = NULL`. A late event is slotted into the right place in the history.
CREATE OR REFRESH STREAMING TABLE silver.shipments_history
COMMENT 'Full history per shipment (SCD Type 2) ordered by sequence_num';

CREATE FLOW shipments_scd2_flow AS AUTO CDC INTO silver.shipments_history
FROM STREAM(silver.shipments_cdc_clean)
KEYS (shipment_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY sequence_num
COLUMNS * EXCEPT (operation, sequence_num)
STORED AS SCD TYPE 2;

-- ### Dataset 5: `gold.carrier_delivery_kpis` materialized view
--
-- Per carrier, joined to `silver.carriers` (built by notebook 06):
-- - a delivery is **on time** when its delivery date is on or before `promised_date`
-- - **transit days** = days between the shipment date and the delivery date
-- - `on_time_pct` rounded to 1 decimal, `avg_transit_days` to 2 decimals
CREATE OR REFRESH MATERIALIZED VIEW gold.carrier_delivery_kpis
COMMENT 'Delivery KPIs per carrier: shipments, delivered, on-time count and %, average transit days'
AS
SELECT
  c.carrier_id,
  c.carrier_name,
  c.service_level,
  c.sla_days,
  COUNT(s.shipment_id)                                                                  AS shipments,
  COUNT_IF(s.delivered_ts IS NOT NULL)                                                  AS delivered,
  COUNT_IF(s.delivered_ts IS NOT NULL AND to_date(s.delivered_ts) <= s.promised_date)   AS delivered_on_time,
  CAST(ROUND(100.0 * COUNT_IF(s.delivered_ts IS NOT NULL AND to_date(s.delivered_ts) <= s.promised_date)
             / NULLIF(COUNT_IF(s.delivered_ts IS NOT NULL), 0), 1) AS DECIMAL(5,1))      AS on_time_pct,
  CAST(ROUND(AVG(CASE WHEN s.delivered_ts IS NOT NULL
                      THEN datediff(to_date(s.delivered_ts), to_date(s.shipped_ts)) END), 2) AS DECIMAL(6,2)) AS avg_transit_days
FROM silver.shipments s
JOIN silver.carriers c
  ON s.carrier_id = c.carrier_id
GROUP BY c.carrier_id, c.carrier_name, c.service_level, c.sla_days;

