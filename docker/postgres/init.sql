CREATE TABLE IF NOT EXISTS transactions_raw (
  event_id TEXT PRIMARY KEY,
  user_id TEXT,
  amount NUMERIC,
  currency TEXT,
  status TEXT,
  merchant TEXT,
  event_time TIMESTAMP,
  ingest_time TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS app_events_raw (
  event_id TEXT PRIMARY KEY,
  user_id TEXT,
  event_type TEXT,
  device TEXT,
  ip TEXT,
  event_time TIMESTAMP,
  ingest_time TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS transaction_agg_1m (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  merchant TEXT,
  status TEXT,
  tx_count BIGINT,
  total_amount NUMERIC,
  PRIMARY KEY (window_start, window_end, merchant, status)
);
