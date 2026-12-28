SHOW CREATE TABLE staging.sp500_parsed;

SHOW CREATE TABLE staging.sp500_classified;

SHOW CREATE TABLE staging.sp500_valid_view;

SHOW CREATE TABLE staging.sp500_errors_view;

SHOW CREATE TABLE storage.sp500_clean;

SHOW CREATE TABLE staging.sp500_errors;

SHOW CREATE TABLE storage.sp500_batches;

SELECT count() AS raw_rows FROM staging.sp500_raw;

SELECT count() AS pending_rows
FROM staging.sp500_raw
WHERE record_inserted_at > (SELECT max(until_ts) FROM storage.sp500_batches);

SELECT until_ts, raw_count, inserted_rows, inserted_errors,
       raw_count - inserted_rows - inserted_errors AS delta, finished_at
FROM storage.sp500_batches
WHERE raw_count > 0
ORDER BY until_ts;

SELECT toString(greatest(last_ok, last_raw)) AS upper_bound,
       toString(last_ok) AS lower_bound
FROM (
    SELECT (SELECT max(record_inserted_at) FROM staging.sp500_raw) AS last_raw,
           (SELECT max(until_ts) FROM storage.sp500_batches) AS last_ok
);

SELECT *
FROM staging.sp500_valid_view(
    inserted_at_start=(SELECT min(record_inserted_at) - INTERVAL 1 MILLISECOND FROM staging.sp500_raw),
    inserted_at_end=(SELECT max(record_inserted_at) FROM staging.sp500_raw)
)
ORDER BY _offset, _partition
LIMIT 10;

SELECT *
FROM staging.sp500_errors_view(
    inserted_at_start=(SELECT min(record_inserted_at) - INTERVAL 1 MILLISECOND FROM staging.sp500_raw),
    inserted_at_end=(SELECT max(record_inserted_at) FROM staging.sp500_raw)
)
ORDER BY _offset, _partition
LIMIT 10;

SELECT
    (SELECT count() FROM staging.sp500_valid_view(
        inserted_at_start=(SELECT max(until_ts) FROM storage.sp500_batches),
        inserted_at_end=(SELECT max(record_inserted_at) FROM staging.sp500_raw)
    )) AS new_valid,
    (SELECT count() FROM staging.sp500_errors_view(
        inserted_at_start=(SELECT max(until_ts) FROM storage.sp500_batches),
        inserted_at_end=(SELECT max(record_inserted_at) FROM staging.sp500_raw)
    )) AS new_errors;

SELECT count() FROM storage.sp500_clean
WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772'
  AND raw_record_inserted_at <= '2026-12-26 20:20:30.217';

/*
INSERT INTO storage.sp500_clean
    (ticker, event_time, open, high, low, close, volume,
     _topic, _partition, _offset, raw_record_inserted_at)
SELECT *
FROM staging.sp500_valid_view(
    inserted_at_start='2026-12-26 20:20:03.772',
    inserted_at_end='2026-12-26 20:20:30.217'
)
WHERE (_topic, _partition, _offset) NOT IN (
    SELECT _topic, _partition, _offset
    FROM storage.sp500_clean
    WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772'
      AND raw_record_inserted_at <= '2026-12-26 20:20:30.217'
);
*/

SELECT count() FROM storage.sp500_clean
WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772'
  AND raw_record_inserted_at <= '2026-12-26 20:20:30.217';

SELECT count() FROM staging.sp500_errors
WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772'
  AND raw_record_inserted_at <= '2026-12-26 20:20:30.217';

/*
INSERT INTO staging.sp500_errors
    (ticker, date, open, high, low, close, volume, _message_timestamp,
     _topic, _partition, _offset, _error, _raw_message, raw_record_inserted_at, error_reason)
SELECT *
FROM staging.sp500_errors_view(
    inserted_at_start='2026-12-26 20:20:03.772',
    inserted_at_end='2026-12-26 20:20:30.217'
)
WHERE (_topic, _partition, _offset) NOT IN (
    SELECT _topic, _partition, _offset
    FROM staging.sp500_errors
    WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772'
      AND raw_record_inserted_at <= '2026-12-26 20:20:30.217'
);
*/

SELECT count() FROM staging.sp500_errors
WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772'
  AND raw_record_inserted_at <= '2026-12-26 20:20:30.217';

SELECT count() AS raw_rows, uniqExact(_topic, _partition, _offset) AS raw_keys
FROM staging.sp500_raw
WHERE record_inserted_at > '2026-12-26 20:20:03.772'
  AND record_inserted_at <= '2026-12-26 20:20:30.217';

SELECT countIf(kind=1) AS valid_rows, countIf(kind=0) AS error_rows,
       uniqExact(_topic, _partition, _offset) AS output_keys,
       countIf((_topic, _partition, _offset) NOT IN (
           SELECT _topic, _partition, _offset
           FROM staging.sp500_raw
           WHERE record_inserted_at > '2026-12-26 20:20:03.772'
             AND record_inserted_at <= '2026-12-26 20:20:30.217'
       )) AS extra_keys
FROM (
    SELECT _topic, _partition, _offset, 1 AS kind FROM storage.sp500_clean
    WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772'
      AND raw_record_inserted_at <= '2026-12-26 20:20:30.217'
    UNION ALL
    SELECT _topic, _partition, _offset, 0 AS kind FROM staging.sp500_errors
    WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772'
      AND raw_record_inserted_at <= '2026-12-26 20:20:30.217'
);

/*
INSERT INTO storage.sp500_batches
    (run_id, until_ts, raw_count, inserted_rows, inserted_errors)
SELECT unhex('6d616e75616c5f5f323032362d31322d32365431373a32303a35332e3532343832342b30303a3030'),
       toDateTime64('2026-12-26 20:20:30.217', 3, 'Europe/Moscow'), 113718, 100073, 13645
WHERE NOT EXISTS (
    SELECT 1 FROM storage.sp500_batches
    WHERE run_id = unhex('6d616e75616c5f5f323032362d31322d32365431373a32303a35332e3532343832342b30303a3030')
)
AND (SELECT max(until_ts) FROM storage.sp500_batches) = '2026-12-26 20:20:03.772'
AND (SELECT count() FROM staging.sp500_raw
     WHERE record_inserted_at > '2026-12-26 20:20:03.772' AND record_inserted_at <= '2026-12-26 20:20:30.217') = 113718
AND (SELECT count() FROM storage.sp500_clean
     WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772' AND raw_record_inserted_at <= '2026-12-26 20:20:30.217') = 100073
AND (SELECT count() FROM staging.sp500_errors
     WHERE raw_record_inserted_at > '2026-12-26 20:20:03.772' AND raw_record_inserted_at <= '2026-12-26 20:20:30.217') = 13645;
*/

SELECT run_id, until_ts, raw_count, inserted_rows, inserted_errors, finished_at
FROM storage.sp500_batches
WHERE startsWith(run_id, 'manual__')
ORDER BY finished_at DESC
LIMIT 2;
