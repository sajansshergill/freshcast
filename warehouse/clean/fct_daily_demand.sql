-- Clean layer: conform transactions to one row per store/sku/day.
-- Deduplicates on event_id (handles Pub/Sub at-least-once redelivery).
CREATE OR REPLACE TABLE `freshcast.clean.fct_daily_demand`
PARTITION BY date
CLUSTER BY store_id, sku AS
WITH deduped AS (
  SELECT * EXCEPT(rn) FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _ingested_at DESC) rn
    FROM `freshcast.raw.transactions`
  ) WHERE rn = 1
)
SELECT
  store_id,
  sku,
  DATE(ts)                       AS date,
  SUM(units)                     AS units,
  AVG(CAST(promo_flag AS FLOAT64)) AS promo_rate,
  AVG(unit_price)                AS avg_price
FROM deduped
GROUP BY store_id, sku, DATE(ts);