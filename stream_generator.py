import argparse
import csv
import json
import time
from collections import Counter
from pathlib import Path

TOPIC = "sp500_stream"
CSV = Path(__file__).parent / "data" / "sp500-daily-tickers-2025.csv"
FIELDS = ["ticker", "date", "open", "high", "low", "close", "volume"]
FAULTS = [
    ("volume", "-1"), ("date", "not-a-date"), ("ticker", ""),
    ("open", "0"), ("high", "-1"), ("low", None), ("close", "oops"),
    ("low", "999999"),
]


def encode(row, n):
    if n % 25 == 0:
        return ('{"broken_json_payload": ' + str(n)).encode(), "broken"
    kind = "valid"
    if n % 10 == 0:
        field, value = FAULTS[(n // 10 - n // 50 - 1) % len(FAULTS)]
        row = dict(row, **{field: value})
        kind = "business"
    return json.dumps(row, separators=(",", ":")).encode(), kind


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", type=Path, default=CSV)
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--start", type=int, default=1)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--delay-ms", type=float, default=0)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.start < 1 or (args.limit is not None and args.limit < 1) or args.delay_ms < 0:
        parser.error("Проверьте границы и задержку")
    stats, delivered, failures = Counter(), Counter(), []

    def ack(err, msg):
        if err:
            failures.append(str(err))
        else:
            delivered[msg.partition()] += 1

    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True,
                             "acks": "all", "linger.ms": 10, "message.timeout.ms": 60000})
        if len(producer.list_topics(TOPIC, timeout=15).topics[TOPIC].partitions) != 3:
            raise RuntimeError("Нужны три партиции sp500_stream")
    with args.csv.open(encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        if reader.fieldnames != FIELDS:
            raise ValueError(f"Неожиданный заголовок {reader.fieldnames}")
        for n, row in enumerate(reader, 1):
            if n < args.start:
                continue
            if args.limit is not None and n >= args.start + args.limit:
                break
            payload, kind = encode(row, n)
            stats[kind] += 1
            if args.dry_run:
                continue
            while True:
                try:
                    producer.produce(TOPIC, payload, partition=(n - 1) % 3, on_delivery=ack)
                    break
                except BufferError:
                    producer.poll(0.25)
            producer.poll(0)
            if args.delay_ms:
                time.sleep(args.delay_ms / 1000)
    if not stats:
        raise ValueError("Пустой диапазон")
    if not args.dry_run:
        pending = producer.flush(75)
        if failures or pending or sum(delivered.values()) != sum(stats.values()):
            raise RuntimeError((pending, failures[:3], delivered))
    print(json.dumps(dict(start=args.start, total=sum(stats.values()), types=stats,
                          delivered=delivered, dry_run=args.dry_run), sort_keys=True))


if __name__ == "__main__":
    main()
