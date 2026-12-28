CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

CREATE TABLE IF NOT EXISTS staging.sp500_queue
(
    ticker Nullable(String), date Nullable(String),
    open Nullable(String), high Nullable(String), low Nullable(String),
    close Nullable(String), volume Nullable(String)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'sp500_stream',
         kafka_group_name = 'clickhouse_sp500_group',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_handle_error_mode = 'stream',
         kafka_flush_interval_ms = 3000,
         kafka_max_block_size = 10000;

CREATE TABLE IF NOT EXISTS staging.sp500_raw
(
    ticker Nullable(String), date Nullable(String),
    open Nullable(String), high Nullable(String), low Nullable(String),
    close Nullable(String), volume Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3),
    _topic LowCardinality(String), _partition UInt64, _offset UInt64,
    _error Nullable(String), _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

CREATE TABLE IF NOT EXISTS staging.sp500_errors
(
    ticker Nullable(String), date Nullable(String),
    open Nullable(String), high Nullable(String), low Nullable(String),
    close Nullable(String), volume Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String), _partition UInt64, _offset UInt64,
    _error Nullable(String), _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3),
    INDEX ix_error_time raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX ix_error_partition _partition TYPE set(3) GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(raw_record_inserted_at)
ORDER BY (error_reason, _partition, _offset)
SETTINGS index_granularity = 256;

CREATE VIEW IF NOT EXISTS staging.sp500_parsed AS
SELECT *,
    parseDateTime64BestEffortOrNull(date, 3, 'UTC') AS ts,
    toDecimal64OrNull(open, 6) AS o,
    toDecimal64OrNull(high, 6) AS h,
    toDecimal64OrNull(low, 6) AS l,
    toDecimal64OrNull(close, 6) AS c,
    toUInt64OrNull(volume) AS v
FROM staging.sp500_raw;

CREATE VIEW IF NOT EXISTS staging.sp500_classified AS
SELECT *,
    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        NOT match(ifNull(ticker,''), '^[A-Z]{1,5}([.][A-Z])?$'), 'invalid_ticker',
        ts IS NULL OR toYear(ts) != 2025 OR
          concat(formatDateTime(ts, '%Y-%m-%d %H:%i:%S', 'UTC'), '+00:00') != date, 'invalid_date',
        NOT match(ifNull(open,''), '^[0-9]{1,12}([.][0-9]{1,6})?$') OR o IS NULL OR o <= 0, 'invalid_open',
        NOT match(ifNull(high,''), '^[0-9]{1,12}([.][0-9]{1,6})?$') OR h IS NULL OR h <= 0, 'invalid_high',
        NOT match(ifNull(low,''), '^[0-9]{1,12}([.][0-9]{1,6})?$') OR l IS NULL OR l <= 0, 'invalid_low',
        NOT match(ifNull(close,''), '^[0-9]{1,12}([.][0-9]{1,6})?$') OR c IS NULL OR c <= 0, 'invalid_close',
        l > least(o,c) OR h < greatest(o,c), 'inconsistent_ohlc',
        NOT match(ifNull(volume,''), '^[0-9]{1,19}$') OR v IS NULL OR v = 0, 'invalid_volume',
        ''
    ) AS error_reason
FROM staging.sp500_parsed;

CREATE VIEW IF NOT EXISTS staging.sp500_valid_view AS
SELECT assumeNotNull(ticker) AS symbol, assumeNotNull(ts) AS event_time,
       assumeNotNull(o) AS price_open, assumeNotNull(h) AS price_high,
       assumeNotNull(l) AS price_low, assumeNotNull(c) AS price_close,
       assumeNotNull(v) AS shares, _topic, _partition, _offset,
       record_inserted_at AS raw_record_inserted_at
FROM staging.sp500_classified
WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
  AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
  AND _error IS NULL AND error_reason = '';

CREATE VIEW IF NOT EXISTS staging.sp500_errors_view AS
SELECT ticker, date, open, high, low, close, volume,
       _message_timestamp, _topic, _partition, _offset, _error, _raw_message,
       record_inserted_at AS raw_record_inserted_at, error_reason
FROM staging.sp500_classified
WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
  AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
  AND error_reason != '';

CREATE TABLE IF NOT EXISTS storage.sp500_clean
(
    ticker LowCardinality(String), event_time DateTime64(3, 'UTC'),
    open Decimal(18,6), high Decimal(18,6), low Decimal(18,6), close Decimal(18,6),
    volume UInt64, _topic LowCardinality(String), _partition UInt64, _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3),
    INDEX ix_volume volume TYPE minmax GRANULARITY 1,
    INDEX ix_raw_time raw_record_inserted_at TYPE minmax GRANULARITY 1,
    PROJECTION by_session (SELECT event_time, ticker, open, high, low, close, volume ORDER BY (event_time, ticker))
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (ticker, event_time)
SETTINGS index_granularity = 256;

CREATE TABLE IF NOT EXISTS storage.sp500_batches
(
    run_id String, until_ts DateTime64(3,'Europe/Moscow'),
    raw_count UInt64, inserted_rows UInt64, inserted_errors UInt64,
    finished_at DateTime64(3,'Europe/Moscow') DEFAULT now64(3)
)
ENGINE = MergeTree ORDER BY (until_ts,run_id);

CREATE TABLE IF NOT EXISTS data_marts.sp500_daily
(
    period Date, direction LowCardinality(String),
    events_cnt AggregateFunction(count),
    shares_sum AggregateFunction(sum, UInt64),
    close_avg AggregateFunction(avg, Float64),
    low_min AggregateFunction(min, Decimal(18,6)),
    high_max AggregateFunction(max, Decimal(18,6)),
    shares_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(period)
ORDER BY (period, direction);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_sp500_daily
TO data_marts.sp500_daily AS
SELECT toDate(event_time) AS period, multiIf(close > open, 'up', close < open, 'down', 'flat') AS direction,
       countState() AS events_cnt, sumState(volume) AS shares_sum,
       avgState(toFloat64(close)) AS close_avg, minState(low) AS low_min,
       maxState(high) AS high_max, quantileTDigestState(0.95)(toFloat64(volume)) AS shares_p95
FROM storage.sp500_clean
GROUP BY period, direction;

CREATE VIEW IF NOT EXISTS data_marts.v_sp500_daily AS
SELECT period, direction, countMerge(events_cnt) AS events,
       sumMerge(shares_sum) AS shares, avgMerge(close_avg) AS avg_close,
       minMerge(low_min) AS min_low, maxMerge(high_max) AS max_high,
       quantileTDigestMerge(0.95)(shares_p95) AS p95_volume
FROM data_marts.sp500_daily
GROUP BY period, direction;

CREATE TABLE IF NOT EXISTS data_marts.sp500_monthly
(
    period Date, ticker LowCardinality(String),
    events_cnt AggregateFunction(count),
    shares_sum AggregateFunction(sum, UInt64),
    close_avg AggregateFunction(avg, Float64),
    low_min AggregateFunction(min, Decimal(18,6)),
    high_max AggregateFunction(max, Decimal(18,6)),
    shares_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(period)
ORDER BY (period, ticker);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_sp500_monthly
TO data_marts.sp500_monthly AS
SELECT toStartOfMonth(event_time) AS period, ticker,
       countState() AS events_cnt, sumState(volume) AS shares_sum,
       avgState(toFloat64(close)) AS close_avg, minState(low) AS low_min,
       maxState(high) AS high_max, quantileTDigestState(0.95)(toFloat64(volume)) AS shares_p95
FROM storage.sp500_clean
GROUP BY period, ticker;

CREATE VIEW IF NOT EXISTS data_marts.v_sp500_monthly AS
SELECT period, ticker, countMerge(events_cnt) AS events,
       sumMerge(shares_sum) AS shares, avgMerge(close_avg) AS avg_close,
       minMerge(low_min) AS min_low, maxMerge(high_max) AS max_high,
       quantileTDigestMerge(0.95)(shares_p95) AS p95_volume
FROM data_marts.sp500_monthly
GROUP BY period, ticker;

CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_sp500_kafka TO staging.sp500_raw AS
SELECT ticker, date, open, high, low, close, volume,
       _timestamp_ms AS _message_timestamp, _topic, _partition, _offset,
       nullIf(_error, '') AS _error, nullIf(_raw_message, '') AS _raw_message
FROM staging.sp500_queue;
