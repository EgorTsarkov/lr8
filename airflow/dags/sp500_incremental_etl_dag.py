import logging
from datetime import datetime

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from sp500_callbacks import DEFAULT_ARGS

CLICKHOUSE_CONN_ID = "click_test"
WATERMARK = """
SELECT toString(greatest(last_ok, last_raw)) AS upper_bound,
       toString(last_ok) AS lower_bound
FROM (
    SELECT (SELECT max(record_inserted_at) FROM staging.sp500_raw) AS last_raw,
           (SELECT max(until_ts) FROM storage.sp500_batches) AS last_ok
)
"""
KEY = "(_topic, _partition, _offset)"
CLEAN = "storage.sp500_clean"
ERRORS = "staging.sp500_errors"
TARGETS = {
    CLEAN: ("valid", "ticker,event_time,open,high,low,close,volume,_topic,_partition,_offset,raw_record_inserted_at"),
    ERRORS: ("errors", "ticker,date,open,high,low,close,volume,_message_timestamp,_topic,_partition,_offset,_error,_raw_message,raw_record_inserted_at,error_reason"),
}


def bounds(ti):
    upper, lower = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0]
    for value in (upper, lower):
        datetime.strptime(value, "%Y-%m-%d %H:%M:%S.%f")
    return lower, upper


def load(ti, target):
    lower, upper = bounds(ti)
    view, columns = TARGETS[target]
    hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
    window = f"raw_record_inserted_at > '{lower}' AND raw_record_inserted_at <= '{upper}'"
    count_sql = f"SELECT count() FROM {target} WHERE {window}"
    before = hook.get_first(count_sql)[0]
    hook.run(f"""
        INSERT INTO {target} ({columns})
        SELECT * FROM staging.sp500_{view}_view(
            inserted_at_start='{lower}', inserted_at_end='{upper}')
        WHERE {KEY} NOT IN (SELECT {KEY} FROM {target} WHERE {window})
    """)
    inserted = hook.get_first(count_sql)[0] - before
    logging.info("%s (%s, %s] inserted=%d", target, lower, upper, inserted)
    return inserted


with DAG(
    dag_id="sp500_incremental_etl_dag", default_args=DEFAULT_ARGS,
    schedule_interval="*/30 * * * *", catchup=False, max_active_runs=1,
    tags=["clickhouse", "sp500", "lab8"],
) as dag:
    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data", conn_id=CLICKHOUSE_CONN_ID,
        sql="""SELECT count() FROM staging.sp500_raw
               {% if dag_run.conf.get('from_kafka') %}
               WHERE record_inserted_at > (SELECT max(until_ts) FROM storage.sp500_batches)
               {% endif %}""",
        mode="reschedule", poke_interval=10, timeout=90, soft_fail=True,
    )

    @task_group(group_id="load_group")
    def load_group():
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at", conn_id=CLICKHOUSE_CONN_ID,
            sql=WATERMARK, do_xcom_push=True,
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:
            return load(kwargs["ti"], CLEAN)

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:
            return load(kwargs["ti"], ERRORS)

        valid, errors = load_valid_data(), load_error_data()
        get_max_raw_inserted_at >> [valid, errors]
        return {"valid": valid, "errors": errors, "watermark": get_max_raw_inserted_at}

    @task(task_id="check_results", multiple_outputs=False)
    def check_results(valid_rows: int, error_rows: int, **kwargs) -> dict:
        ti = kwargs["ti"]
        lower, upper = bounds(ti)
        hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
        src = f"record_inserted_at > '{lower}' AND record_inserted_at <= '{upper}'"
        dst = f"raw_record_inserted_at > '{lower}' AND raw_record_inserted_at <= '{upper}'"
        raw, unique_raw = hook.get_first(
            f"SELECT count(), uniqExact{KEY} FROM staging.sp500_raw WHERE {src}")
        good, bad, unique_out, extra = hook.get_first(f"""
            SELECT countIf(kind=1), countIf(kind=0), uniqExact{KEY},
                   countIf({KEY} NOT IN (SELECT {KEY} FROM staging.sp500_raw WHERE {src}))
            FROM (
                SELECT _topic,_partition,_offset,1 AS kind FROM {CLEAN} WHERE {dst}
                UNION ALL
                SELECT _topic,_partition,_offset,0 AS kind FROM {ERRORS} WHERE {dst}
            )
        """)
        if not (raw == unique_raw == good + bad == unique_out and extra == 0
                and 0 <= valid_rows <= good and 0 <= error_rows <= bad):
            raise ValueError(f"Дисбаланс: {raw=} {unique_raw=} {good=} {bad=} {unique_out=} {extra=}")
        summary = {"inserted_rows": valid_rows, "inserted_errors": error_rows}
        logging.info("Баланс окна %s = %s + %s. Новые строки %s", raw, good, bad, summary)
        run_id = ti.run_id.encode().hex()
        hook.run(f"""
            INSERT INTO storage.sp500_batches
                (run_id, until_ts, raw_count, inserted_rows, inserted_errors)
            SELECT unhex('{run_id}'), toDateTime64('{upper}',3,'Europe/Moscow'),
                   {raw}, {valid_rows}, {error_rows}
            WHERE NOT EXISTS (SELECT 1 FROM storage.sp500_batches WHERE run_id=unhex('{run_id}'))
        """)
        return summary

    @task(task_id="notify")
    def notify(summary):
        logging.info("Загрузка завершена. Итог %s", summary)

    result = load_group()
    wait_for_new_raw_data >> result["watermark"]
    notify(check_results(result["valid"], result["errors"]))
