SELECT 'raw' AS variant, count(), sum(v)
FROM staging.sp500_classified
WHERE error_reason='' AND ts >= '2025-06-16 00:00:00' AND ts < '2025-06-17 00:00:00'
SETTINGS use_query_cache=0, use_query_condition_cache=0, max_threads=2;

SELECT 'base' AS variant, count(), sum(volume)
FROM storage.sp500_clean
WHERE event_time >= '2025-06-16 00:00:00' AND event_time < '2025-06-17 00:00:00'
SETTINGS optimize_use_projections=0, use_skip_indexes=0,
         use_query_cache=0, use_query_condition_cache=0, max_threads=2;

SELECT 'projection' AS variant, count(), sum(volume)
FROM storage.sp500_clean
WHERE event_time >= '2025-06-16 00:00:00' AND event_time < '2025-06-17 00:00:00'
SETTINGS optimize_use_projections=1, use_skip_indexes=1,
         use_query_cache=0, use_query_condition_cache=0, max_threads=2;

SELECT 'mart' AS variant, sum(events), sum(shares)
FROM data_marts.v_sp500_daily
WHERE period='2025-06-16'
SETTINGS use_query_cache=0, use_query_condition_cache=0, max_threads=2;

SELECT 'skip_off' AS variant, count(), sum(volume)
FROM storage.sp500_clean
WHERE volume >= 300000000
SETTINGS optimize_use_projections=0, use_skip_indexes=0,
         use_query_cache=0, use_query_condition_cache=0, max_threads=2;

SELECT 'skip_on' AS variant, count(), sum(volume)
FROM storage.sp500_clean
WHERE volume >= 300000000
SETTINGS optimize_use_projections=0, use_skip_indexes=1,
         use_query_cache=0, use_query_condition_cache=0, max_threads=2;

EXPLAIN indexes=1, projections=1
SELECT count(), sum(volume)
FROM storage.sp500_clean
WHERE event_time >= '2025-06-16 00:00:00' AND event_time < '2025-06-17 00:00:00'
SETTINGS optimize_use_projections=0, use_skip_indexes=0,
         use_query_cache=0, use_query_condition_cache=0, max_threads=2;

EXPLAIN indexes=1, projections=1
SELECT count(), sum(volume)
FROM storage.sp500_clean
WHERE event_time >= '2025-06-16 00:00:00' AND event_time < '2025-06-17 00:00:00'
SETTINGS optimize_use_projections=1, use_skip_indexes=1,
         use_query_cache=0, use_query_condition_cache=0, max_threads=2;

EXPLAIN indexes=1, projections=1
SELECT count(), sum(volume)
FROM storage.sp500_clean
WHERE volume >= 300000000
SETTINGS optimize_use_projections=0, use_skip_indexes=1,
         use_query_cache=0, use_query_condition_cache=0, max_threads=2;

SYSTEM FLUSH LOGS;

SELECT extract(query, 'SELECT ''([a-z_]+)'' AS variant') AS test,
       query_duration_ms, read_rows, read_bytes, projections, query_id
FROM system.query_log
WHERE type = 'QueryFinish' AND query_kind = 'Select'
  AND event_date >= yesterday()
  AND position(query, 'AS variant,') > 0
  AND position(query, 'sp500_') > 0
  AND position(query, 'system.query_log') = 0
  AND test IN ('raw','base','projection','mart','skip_off','skip_on')
ORDER BY event_time_microseconds DESC
LIMIT 1 BY test;

WITH runs AS (
    SELECT substring(query_id, 1, 17) AS series,
           extract(query_id, '_(raw|base|projection|mart|skip_off|skip_on)_[1-7]$') AS variant,
           query_id, event_time_microseconds, query_duration_ms, read_rows, read_bytes
    FROM system.query_log
    WHERE type = 'QueryFinish'
      AND match(query_id, '^lr8_[0-9a-f]{12}_(raw|base|projection|mart|skip_off|skip_on)_[1-7]$')
)
SELECT variant, count() AS runs_count,
       medianExact(query_duration_ms) AS median_ms,
       medianExact(read_rows) AS median_rows,
       medianExact(read_bytes) AS median_bytes
FROM runs
WHERE series IN (
    SELECT series FROM runs
    GROUP BY series
    HAVING uniqExact(query_id) = 42 AND count() = 42
    ORDER BY max(event_time_microseconds) DESC
    LIMIT 1
)
GROUP BY variant
ORDER BY variant;
