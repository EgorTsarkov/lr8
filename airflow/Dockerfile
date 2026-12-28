FROM apache/airflow:2.11.2
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.11.2" \
    "apache-airflow-providers-clickhousedb==2.0.0" \
    "apache-airflow-providers-apache-kafka==1.10.0" \
    && pip check
