import logging
from datetime import datetime, timedelta


def on_failure_alert(context):
    ti = context["task_instance"]
    logging.error("[ALERT] DAG=%s task=%s run=%s error=%s",
                  ti.dag_id, ti.task_id, ti.run_id, context.get("exception"))


DEFAULT_ARGS = dict(owner="airflow", start_date=datetime(2026, 10, 1),
                    retries=1, retry_delay=timedelta(seconds=30),
                    sla=timedelta(minutes=15), on_failure_callback=on_failure_alert)


def check_kafka_message(message):
    if message.value():
        logging.info("Сигнал Kafka: partition=%s offset=%s", message.partition(), message.offset())
        return True
    return False


def process_consumed_batch(message):
    if message.error():
        raise RuntimeError(message.error())
    offset = message.offset()
    if offset < 4 or offset % 5000 == 0:
        logging.info("[Consumed] partition=%s offset=%s payload=%s",
                     message.partition(), offset, message.value()[:120])
