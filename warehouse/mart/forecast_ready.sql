-- Mart: forecast-ready feature table. Only slices that passed the forecast gate
-- are materialized here; quarantined (store_id, feed) pairs are excluded upstream.
CREATE OR REPLACE TABLE `freshcast.mart.forecast_ready`
PARTITION BY date
CLUSTER BY store_id, sku AS
SELECT
  d.store_id,
  d.sku,
  d.date,
  d.units,
  d.promo_rate,
  EXTRACT(DAYOFWEEK FROM d.date) AS dow,
  IF(EXTRACT(DAYOFWEEK FROM d.date) IN (1, 7), 1, 0) AS is_weekend,
  LAG(d.units, 1) OVER w AS lag_1,
  LAG(d.units, 7) OVER w AS lag_7,
  AVG(d.units) OVER (PARTITION BY d.store_id, d.sku ORDER BY d.date
                     ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS roll_7
FROM `freshcast.clean.fct_daily_demand` d
WINDOW w AS (PARTITION BY d.store_id, d.sku ORDER BY d.date);