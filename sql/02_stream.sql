SELECT database, name, engine
FROM system.tables
WHERE database IN ('staging', 'storage', 'data_marts')
  AND name LIKE '%sp500%'
ORDER BY database, name;

SHOW CREATE TABLE staging.sp500_queue;

SHOW CREATE TABLE staging.mv_sp500_kafka;

SHOW CREATE TABLE staging.sp500_raw;

SELECT _topic, _partition, min(_offset) AS first_offset,
       max(_offset) AS last_offset, count() AS messages,
       uniqExact(_offset) AS distinct_offsets
FROM staging.sp500_raw
GROUP BY _topic, _partition
ORDER BY _partition;

SELECT 3 * _offset + _partition + 1 AS event_number,
       ticker, date, open, high, low, close, volume,
       _message_timestamp, record_inserted_at, _topic, _partition, _offset,
       _error, _raw_message
FROM staging.sp500_raw
ORDER BY event_number
LIMIT 25;

SELECT _partition, _offset, _raw_message, _error
FROM staging.sp500_raw
WHERE _error IS NOT NULL
ORDER BY _partition, _offset
LIMIT 3;
