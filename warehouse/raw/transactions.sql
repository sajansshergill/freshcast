-- BigQuery raw landing for transactions.
-- Append-only, partitioned by ingest date, clustered for store/sku scans.
CREATE TABLE IF NOT EXISTS `freshcast.raw.transactions` (
  event_id   STRING NOT NULL,
  store_id   INT64  NOT NULL,
  sku        STRING NOT NULL,
  ts         TIMESTAMP NOT NULL,
  units      INT64,
  unit_price FLOAT64,
  promo_flag INT64,
  _ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(ts)
CLUSTER BY store_id, sku;