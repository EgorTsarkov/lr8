import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
from urllib.request import Request, urlopen
from urllib.error import URLError

ROOT = Path(__file__).resolve().parent
os.chdir(ROOT)
WATCH = "sp500_kafka_watcher_dag"
ETL = "sp500_incremental_etl_dag"
AUTH = base64.b64encode(b"student:sp500demo").decode()
API = "http://127.0.0.1:18080/api/v1/dags/"


def compose(*args, capture=False):
    return subprocess.run(["docker", "compose", *args], check=True, text=True,
                          encoding="utf-8", stdout=subprocess.PIPE if capture else None).stdout


def api(path, method="GET", payload=None):
    req = Request(API + path, method=method, headers={
        "Authorization": "Basic " + AUTH, "Content-Type": "application/json"},
        data=json.dumps(payload).encode() if payload is not None else None)
    with urlopen(req, timeout=30) as resp:
        return json.load(resp)


def sql(query):
    return compose("exec", "-T", "clickhouse", "clickhouse-client", "--user", "lab",
                   "--password", "sp500demo", "-q", query, capture=True).strip()


def setup():
    if not Path(".env").exists():
        key = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
        with open(".env", "x", encoding="ascii") as f:
            f.write("LAB_FERNET_KEY=" + key + "\n")
            f.write("LAB_WEB_SECRET=" + secrets.token_hex(32) + "\n")
    running = set(compose("ps", "--services", "--status", "running", capture=True).split())
    services = {"clickhouse", "kafka", "airflow-scheduler", "airflow-postgres",
                "airflow-webserver", "airflow-triggerer"}
    if not services.issubset(running):
        compose("build", "airflow-init")
        compose("up", "-d", "--no-build", "clickhouse", "airflow-scheduler",
                "airflow-webserver", "airflow-triggerer")
    for _ in range(60):
        try:
            with urlopen("http://127.0.0.1:18123/ping", timeout=5) as response:
                if response.read().strip() == b"Ok.":
                    break
        except (URLError, ConnectionError, TimeoutError):
            pass
        time.sleep(2)
    else:
        raise RuntimeError("Не отвечает ClickHouse")
    compose("exec", "-T", "clickhouse", "clickhouse-client", "--user", "lab",
            "--password", "sp500demo", "--queries-file", "/lab/01_init.sql")
    for _ in range(90):
        try:
            if all(api(d)["is_active"] for d in (ETL, WATCH)):
                break
        except (URLError, ConnectionError, TimeoutError):
            pass
        time.sleep(5)
    else:
        raise RuntimeError("Airflow не готов. Проверьте docker compose logs")
    for d in (ETL, WATCH):
        if api(d)["is_paused"]:
            api(d, "PATCH", {"is_paused": False})
    print("Airflow http://127.0.0.1:18080 | ClickHouse http://127.0.0.1:18123")


def groups():
    prefix = ("exec", "-T", "kafka")
    server = ("--bootstrap-server", "kafka:9092", "--describe")
    compose(*prefix, "/opt/kafka/bin/kafka-topics.sh", *server, "--topic", "sp500_stream")
    compose(*prefix, "/opt/kafka/bin/kafka-consumer-groups.sh", *server,
            "--group", "clickhouse_sp500_group", "--group", "airflow_kafka_watcher_group")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["setup", "send", "groups", "check", "repeat", "status"])
    parser.add_argument("--start", type=int, default=1)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--delay-ms", type=float, default=0)
    args = parser.parse_args()
    if args.action == "setup":
        setup()
    elif args.action == "send":
        count = int(sql("SELECT count() FROM staging.sp500_raw"))
        if count != args.start - 1:
            raise SystemExit(f"В raw {count} строк. Для продолжения после flush укажите --start {count + 1}")
        cmd = ["exec", "-T", "airflow-scheduler", "python", "stream_generator.py",
               "--start", str(args.start), "--delay-ms", str(args.delay_ms)]
        if args.limit is not None:
            cmd.extend(["--limit", str(args.limit)])
        compose(*cmd)
    elif args.action == "groups":
        groups()
    elif args.action == "check":
        compose("exec", "-T", "clickhouse", "clickhouse-client", "--user", "lab",
                "--password", "sp500demo", "--queries-file", "/lab/04_checks.sql", "--format", "PrettyCompact")
    elif args.action == "repeat":
        print(api(ETL + "/dagRuns", "POST", {"conf": {}})["dag_run_id"])
    else:
        compose("ps")
        for d in (WATCH, ETL):
            for run in api(d + "/dagRuns?order_by=-execution_date&limit=3")["dag_runs"]:
                print(d, run["dag_run_id"], run["state"])
        print(sql("SELECT * FROM storage.sp500_batches ORDER BY finished_at DESC LIMIT 5 FORMAT PrettyCompact"))


if __name__ == "__main__":
    main()
