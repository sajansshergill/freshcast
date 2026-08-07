CREATE TABLE IF NOT EXISTS `freshcast.raw.inventory` (
  store_id INT64  NOT NULL,
  sku      STRING NOT NULL,
  ts       TIMESTAMP NOT NULL,
  on_hand  INT64,
  _ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(ts)
CLUSTER BY store_id, sku;