-- Database
CREATE DATABASE IF NOT EXISTS kryptick;

-- Raw trades
CREATE TABLE IF NOT EXISTS kryptick.raw_trades
(
  symbol LowCardinality(String),
  trade_time DateTime64(3, 'UTC'),
  price Float64,
  quantity Float64,
  is_buyer_maker UInt8
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(trade_time)
ORDER BY (symbol, trade_time);

-- OHLCV bars
CREATE TABLE IF NOT EXISTS kryptick.ohlcv
(
  symbol LowCardinality(String),
  window_size LowCardinality(String),
  window_start DateTime64(3, 'UTC'),
  window_end DateTime64(3, 'UTC'),
  open Float64,
  high Float64,
  low Float64,
  close Float64,
  volume Float64,
  trade_count UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(window_start)
ORDER BY (symbol, window_size, window_start);

-- Volume anomalies
CREATE TABLE IF NOT EXISTS kryptick.volume_anomalies
(
  symbol LowCardinality(String),
  window_size LowCardinality(String),
  window_start DateTime64(3, 'UTC'),
  window_end DateTime64(3, 'UTC'),
  volume Float64,
  rolling_avg Float64,
  spike_ratio Float64,
  detected_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(detected_at)
ORDER BY (symbol, detected_at);

