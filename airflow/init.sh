#!/usr/bin/env bash
set -euo pipefail
airflow db migrate
airflow users create --username student --password sp500demo --firstname Egor --lastname Tsarkov --role Admin --email student@example.invalid
cat > /tmp/lab_connections.json <<'EOF'
{
  "click_test": {"conn_type":"clickhouse","host":"clickhouse","port":8123,"schema":"default","login":"lab","password":"sp500demo"},
  "kafka_default": {"conn_type":"kafka","extra":{"bootstrap.servers":"kafka:9092","group.id":"airflow_kafka_watcher_group","auto.offset.reset":"earliest","enable.auto.commit":false,"security.protocol":"PLAINTEXT","session.timeout.ms":10000}}
}
EOF
airflow connections import /tmp/lab_connections.json --overwrite
