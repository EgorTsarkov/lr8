SHOW CREATE TABLE data_marts.mv_sp500_daily;

SELECT period, direction, countMerge(events_cnt) AS events,
       sumMerge(shares_sum) AS shares, round(avgMerge(close_avg), 2) AS avg_close,
       minMerge(low_min) AS min_low, maxMerge(high_max) AS max_high,
       quantileTDigestMerge(0.95)(shares_p95) AS p95_volume
FROM data_marts.sp500_daily
GROUP BY period, direction ORDER BY period, direction LIMIT 6;

SHOW CREATE TABLE data_marts.mv_sp500_monthly;

SELECT period, ticker, countMerge(events_cnt) AS events,
       sumMerge(shares_sum) AS shares, round(avgMerge(close_avg), 2) AS avg_close,
       minMerge(low_min) AS min_low, maxMerge(high_max) AS max_high,
       quantileTDigestMerge(0.95)(shares_p95) AS p95_volume
FROM data_marts.sp500_monthly
WHERE ticker = 'AAPL'
GROUP BY period, ticker
ORDER BY period;

SELECT 'storage' AS source, count() AS events, sum(volume) AS shares
FROM storage.sp500_clean
UNION ALL
SELECT 'daily', sum(events), sum(shares) FROM data_marts.v_sp500_daily
UNION ALL
SELECT 'monthly', sum(events), sum(shares) FROM data_marts.v_sp500_monthly;

SELECT count() AS groups_checked, countIf(n!=events OR qty!=shares OR abs(a-avg_close)>0.000001
         OR lo!=min_low OR hi!=max_high OR p95_volume<smallest*0.99999
         OR p95_volume>largest*1.00001 OR NOT isFinite(p95_volume)) AS mismatches,
       sum(events), sum(shares), max(abs(q - p95_volume)) AS max_p95_difference
FROM (
    SELECT toDate(event_time) AS period, multiIf(close>open,'up', close<open,'down','flat') AS direction, count() AS n, sum(volume) AS qty,
           avg(toFloat64(close)) AS a, min(low) AS lo, max(high) AS hi,
           min(volume) AS smallest, max(volume) AS largest,
           quantileTDigest(0.95)(toFloat64(volume)) AS q
    FROM storage.sp500_clean GROUP BY period, direction
) AS direct FULL OUTER JOIN data_marts.v_sp500_daily USING (period, direction);

SELECT count() AS groups_checked, countIf(n!=events OR qty!=shares OR abs(a-avg_close)>0.000001
         OR lo!=min_low OR hi!=max_high OR p95_volume<smallest*0.99999
         OR p95_volume>largest*1.00001 OR NOT isFinite(p95_volume)) AS mismatches,
       sum(events), sum(shares), max(abs(q - p95_volume)) AS max_p95_difference
FROM (
    SELECT toStartOfMonth(event_time) AS period, ticker AS ticker, count() AS n, sum(volume) AS qty,
           avg(toFloat64(close)) AS a, min(low) AS lo, max(high) AS hi,
           min(volume) AS smallest, max(volume) AS largest,
           quantileTDigest(0.95)(toFloat64(volume)) AS q
    FROM storage.sp500_clean GROUP BY period, ticker
) AS direct FULL OUTER JOIN data_marts.v_sp500_monthly USING (period, ticker);
