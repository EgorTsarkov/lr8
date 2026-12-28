from collections import Counter
import csv
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from benchmark import query
from stream_generator import CSV, FIELDS, encode


def require(test, message):
    if not test:
        raise ValueError(message)


def profile():
    require(hashlib.sha256(CSV.read_bytes()).hexdigest() ==
            "b54679f9591a219eb5de94e445cf4aeea1fc8cadbbe4bf904eafe487bbed6caf", "Изменился исходный CSV")
    unique, tickers, days = set(), set(), set()
    counts = Counter()
    with CSV.open(encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        require(reader.fieldnames == FIELDS, "Неверные поля CSV")
        for i, row in enumerate(reader, 1):
            t = row["ticker"]
            day = datetime.fromisoformat(row["date"]).date()
            require((t,day) not in unique and t and day.year == 2025, f"Дубликат или неверный ключ {i}")
            unique.add((t,day))
            tickers.add(t)
            days.add(day)
            o,h,l,c = (Decimal(row[k]) for k in FIELDS[2:6])
            require(0 < l <= min(o,c) <= max(o,c) <= h and int(row["volume"]) > 0, f"Неверная свеча {i}")
            payload, kind = encode(row,i)
            counts[kind] += 1
            if i % 25 == 0:
                try:
                    json.loads(payload)
                except json.JSONDecodeError:
                    continue
                raise ValueError(f"Ожидался битый JSON {i}")
            decoded = json.loads(payload)
            require((decoded != row) == (i % 10 == 0), f"Инжекция {i}")
    print(f"CSV {len(unique)} строк, {len(tickers)} тикера, {len(days)} дат, с {min(days)} по {max(days)}")
    print("Ожидания",dict(counts))
    return counts


def verify_mart(name, dim, period, feature):
    sql = f"""
    SELECT count(), countIf(n!=events OR qty!=shares OR abs(a-avg_close)>0.000001
             OR lo!=min_low OR hi!=max_high OR p95_volume<smallest*0.99999
             OR p95_volume>largest*1.00001 OR NOT isFinite(p95_volume)),
           sum(events), sum(shares), max(abs(q - p95_volume))
    FROM (
        SELECT {period} AS period, {feature} AS {dim}, count() AS n, sum(volume) AS qty,
               avg(toFloat64(close)) AS a, min(low) AS lo, max(high) AS hi,
               min(volume) AS smallest, max(volume) AS largest,
               quantileTDigest(0.95)(toFloat64(volume)) AS q
        FROM storage.sp500_clean GROUP BY period, {dim}
    ) AS direct FULL OUTER JOIN data_marts.v_sp500_{name} USING (period, {dim})
    """
    groups, mismatch, rows, qty, diff = query(sql).split()
    require(int(mismatch)==0 and int(rows)==108917 and int(qty)==705171918569, name)
    print(f"{name} | групп {groups}, расхождений точных метрик {mismatch}, записей {rows}, акций {qty}, максимальное расхождение p95 {diff}")


def main():
    counts = profile()
    raw, good, broken, business, bad = map(int, query("""
        SELECT count(), countIf(error_reason=''), countIf(error_reason='kafka_json_parse_error'),
               countIf(error_reason NOT IN ('','kafka_json_parse_error')),
               countIf(multiIf(i%25=0, error_reason!='kafka_json_parse_error' OR empty(ifNull(_raw_message,'')),
                               i%10=0, error_reason IN ('','kafka_json_parse_error'), error_reason!=''))
        FROM (SELECT *, 3*_offset+_partition+1 AS i FROM staging.sp500_classified)
    """).split())
    require([raw,good,broken,business,bad] == [sum(counts.values()),counts["valid"],
            counts["broken"],counts["business"],0], "Маршрутизация")
    print("Проверены все номера событий по offset и partition, ошибок маршрутизации", bad)
    check = (Path(__file__).parent/"sql/04_checks.sql").read_text(encoding="utf-8").split(";")
    get = lambda i: query(check[i].strip())
    require(get(0).split()[-1]=="1" and get(4)=="0", "Баланс или ключи Kafka")
    require(query("""SELECT count() FROM staging.sp500_errors AS e
        INNER JOIN staging.sp500_classified AS r USING (_topic,_partition,_offset)
        WHERE e.error_reason != r.error_reason OR r.error_reason=''""")=="0", "Причины ошибок")
    verify_mart("daily","direction","toDate(event_time)","multiIf(close>open,'up', close<open,'down','flat')")
    verify_mart("monthly","ticker","toStartOfMonth(event_time)","ticker")
    print("OK")


if __name__ == "__main__":
    main()
