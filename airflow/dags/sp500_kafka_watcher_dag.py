from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor as KafkaSensor
from sp500_callbacks import DEFAULT_ARGS

KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "sp500_stream"


class AwaitMessageSensor(KafkaSensor):
    def __init__(self, *, deferrable=True, **kwargs):
        if not deferrable:
            raise ValueError("Этот сенсор работает только через triggerer")
        super().__init__(**kwargs)
        self.deferrable = deferrable


with DAG(
    dag_id="sp500_kafka_watcher_dag", default_args=DEFAULT_ARGS,
    schedule_interval="@continuous", max_active_runs=1, catchup=False,
    tags=["final_project", "kafka", "deferrable"],
) as dag:
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream", kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME], apply_function="sp500_callbacks.check_kafka_message",
        poll_timeout=5, poll_interval=10, deferrable=True,
    )
    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch", kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME], apply_function="sp500_callbacks.process_consumed_batch",
        commit_cadence="end_of_operator",
        max_messages=125000, max_batch_size=50, poll_timeout=10,
    )
    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="sp500_incremental_etl_dag",
        conf={"from_kafka": True}, wait_for_completion=True, poke_interval=10, deferrable=True,
    )
    wait_for_kafka_stream >> consume_microbatch >> trigger_etl_dag
