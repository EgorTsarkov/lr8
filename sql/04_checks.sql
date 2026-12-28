SELECT (SELECT count() FROM staging.sp500_raw) AS raw_n,
       (SELECT count() FROM storage.sp500_clean) AS clean_n,
       (SELECT count() FROM staging.sp500_errors) AS error_n,
       raw_n - clean_n - error_n AS delta,
       (SELECT sum(events) FROM data_marts.v_sp500_daily) AS by_day,
       (SELECT sum(events) FROM data_marts.v_sp500_monthly) AS by_month,
       delta=0 AND clean_n=by_day AND clean_n=by_month AND raw_n>0 AS ok;

SELECT _partition, min(_offset), max(_offset), count(), uniqExact(_offset)
FROM staging.sp500_raw GROUP BY _partition ORDER BY _partition;

SELECT error_reason, count() AS n,
       countIf(notEmpty(_error)) AS with_parser_error,
       countIf(notEmpty(_raw_message)) AS with_payload
FROM staging.sp500_errors
GROUP BY error_reason
ORDER BY n DESC, error_reason;

SELECT _partition, _offset, left(_error, 95), _raw_message
FROM staging.sp500_errors WHERE error_reason='kafka_json_parse_error'
ORDER BY _partition, _offset LIMIT 2;

SELECT count() AS bad_coordinates
FROM (
    SELECT _topic,_partition,_offset
    FROM (
        SELECT _topic,_partition,_offset,1 AS src FROM staging.sp500_raw
        UNION ALL
        SELECT _topic,_partition,_offset,0 AS src FROM storage.sp500_clean
        UNION ALL
        SELECT _topic,_partition,_offset,0 AS src FROM staging.sp500_errors
    )
    GROUP BY _topic,_partition,_offset
    HAVING sum(src) != 1 OR count() != 2
);

SELECT database,table,sum(rows) AS n, formatReadableSize(sum(bytes_on_disk)) AS disk
FROM system.parts WHERE active AND table LIKE '%sp500%' AND database IN ('staging','storage','data_marts')
GROUP BY database,table ORDER BY database,table;

SELECT count() AS total, countIf(error_reason='') AS valid, countIf(error_reason='kafka_json_parse_error') AS broken,
       countIf(error_reason NOT IN ('','kafka_json_parse_error')) AS business,
       countIf(multiIf(i%25=0, error_reason!='kafka_json_parse_error' OR empty(ifNull(_raw_message,'')),
                       i%10=0, error_reason IN ('','kafka_json_parse_error'), error_reason!='')) AS misrouted
FROM (SELECT *, 3*_offset+_partition+1 AS i FROM staging.sp500_classified);

SELECT count() AS wrong_reason
FROM staging.sp500_errors AS e
INNER JOIN staging.sp500_classified AS r USING (_topic, _partition, _offset)
WHERE e.error_reason != r.error_reason OR r.error_reason = '';
