# ЛР8. Потоковая обработка котировок S&P 500

**Царьков Егор Юрьевич, 3413.** [Отчёт PDF](LR8_SP500.pdf), [Отчёт Markdown](REPORT.md)

В проекте обработано 123 768 дневных свечей. Из них 108 917 попали в таблицу фактов, 9 901 отбракованы по правилам качества, 4 950 не прошли разбор JSON. В отчёте приведены схема, скриншоты, границы загрузок и результаты замеров.

[Первый запуск](#first) | [Проверка готового стенда](#demo) | [Скрипты DBeaver](#sql)

<a id="first"></a>

## Первый запуск на чистой ВМ

Учебный пароль в этой копии предназначен для нового стенда в изолированной сети. Для действующего стенда используются его локальные настройки.

На стенде установлены Ubuntu Server 24.04, Python 3.12 и Docker Compose 2.40.3. Для сборки нужны доступ в интернет и права на запуск Docker. Скопируйте папку проекта в домашний каталог Ubuntu. Проверьте адрес сетевого адаптера Host-Only командой `ip -br -4 addr`. Если адрес отличается, замените его в командах ниже и в настройках подключения. Не публикуйте порты с учебными паролями в общедоступной сети.

```bash
cd ~/lr8-sp500
export LAB_VM_IP=192.168.56.101
python3 stream_generator.py --dry-run
python3 lab.py setup
echo "LAB_VM_IP=$LAB_VM_IP" >> .env
chmod 600 .env
python3 lab.py status
```

При первом запуске `setup` создаёт ключ Fernet и секрет веб-сервера, собирает образ Airflow и запускает сервисы. В [compose.yaml](compose.yaml) сервис topic-init создаёт топик, а airflow-init выполняет [настройку подключений](airflow/init.sh). Далее выполняется [01_init.sql](sql/01_init.sql) и включаются оба DAG. Проверьте код выхода 0 у topic-init и airflow-init и три партиции топика.

```bash
docker compose ps -a
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic sp500_stream
```

Дождитесь статуса deferred у wait_for_kafka_stream. На пустом стенде отправьте файл по частям, как при проведении работы. Выполняйте команды по одной. После каждой части проверьте `python3 lab.py status` и `python3 lab.py groups`. Перед следующей отправкой дождитесь завершения ETL и LAG = 0 в обеих группах.

| Команда | Всего строк в raw | Всего в clean | Всего в errors |
|---|---:|---:|---:|
| `python3 lab.py send --limit 51` | 51 | 45 | 6 |
| `python3 lab.py send --start 52 --limit 9999` | 10 050 | 8 844 | 1 206 |
| `python3 lab.py send --start 10051` | 123 768 | 108 917 | 14 851 |

Время и число окон ETL зависят от расписания. Если плановый ETL уже обработал все новые строки, SqlSensor пропустит пустое окно по soft_fail. При разрыве связи проверьте смещения и дождитесь записи в raw. Повторная отправка файла создаст новые сообщения.

После последней партии выполните сверку и замеры.

```bash
python3 lab.py check
python3 verify.py
python3 benchmark.py
```

<a id="demo"></a>

## Запуск на настроенной ВМ в VirtualBox

Включите Ubuntu-Server и подключитесь по SSH к `192.168.56.101`, порт `22`, либо через проброс VirtualBox к `127.0.0.1`, порт `2222`. В Ubuntu выполните команды.

```bash
cd ~/lr8-sp500
docker compose up -d --no-deps --no-build kafka airflow-postgres
docker compose up -d --no-deps --no-build clickhouse
docker compose up -d --no-deps --no-build airflow-triggerer airflow-scheduler
docker compose up -d --no-deps --no-build --force-recreate airflow-webserver
docker compose ps
```

При старте веб-сервер пересоздаётся, чтобы после внезапного выключения ВМ запуску не мешал старый PID-файл. История запусков остаётся в PostgreSQL. Дождитесь статуса healthy у Kafka, ClickHouse, PostgreSQL и веб-сервера Airflow. Перед показом откройте [проверку состояния](http://192.168.56.101:38080/health). У metadatabase, scheduler и triggerer должен быть статус healthy. После запуска достаточно проверить результаты. Весь CSV уже обработан, повторная отправка не нужна.

```bash
python3 lab.py status
python3 lab.py groups
python3 lab.py check
python3 verify.py
```

- [Airflow](http://192.168.56.101:38080), пользователь `student`, пароль `sp500demo`. [Watcher](http://192.168.56.101:38080/dags/sp500_kafka_watcher_dag/grid) ожидает сигнал в состоянии deferred. [ETL](http://192.168.56.101:38080/dags/sp500_incremental_etl_dag/grid) запускается по событию и каждые 30 минут. Интерфейс показывает UTC.
- В DBeaver выберите ClickHouse, хост `192.168.56.101`, порт `38123`, база `default`, пользователь `lab`, пароль `sp500demo`. Имя подключения на учебном стенде `LR8_Ubuntu`.
- Для внешних подключений используется сеть VirtualBox Host-Only. Внутри Ubuntu скрипты работают с адресом 127.0.0.1 и портами 18080 и 18123. Контейнеры обращаются к Kafka по имени `kafka:9092`.
- Для остановки выполните `docker compose stop`. Сохраните тома и файл `.env` с обоими ключами. Файл исключён из ZIP и Git. На машине с 4 ГБ памяти запускайте ЛР8 отдельно от старых стендов.

Команда `python3 lab.py groups` показывает параметры топика и смещения обеих групп. Отдельно проверить смещения можно так.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group clickhouse_sp500_group --group airflow_kafka_watcher_group
```

Для проверки повторной загрузки выполните `python3 lab.py repeat` дважды. После каждого запуска дождитесь success у ETL. В двух новых записях storage.sp500_batches значения inserted_rows и inserted_errors должны быть равны нулю.

<a id="sql"></a>

## Порядок выполнения в DBeaver

В панели «Файлы» раскройте Scripts, затем ЛР8. Скрипты в папке sql содержат тот же код. Установите курсор внутри запроса и нажмите Ctrl+Enter. Для запуска всего файла используйте Alt+X. При открытии файла с другого компьютера выберите подключение к ClickHouse.

| Файл | Действие | Проверка |
|---|---|---|
| [01. Схема](sql/01_init.sql) | Создать базы, таблицы и представления | На готовом стенде можно пропустить. Все команды используют IF NOT EXISTS |
| [02. Поток Kafka](sql/02_stream.sql) | Посмотреть объекты, партиции, первые события и битый JSON | 16 объектов, 3 партиции, по 41 256 сообщений |
| [03. Загрузка ETL](sql/03_etl.sql) | Посмотреть правила, границы загрузки, обе ветви и два последних ручных запуска | После обработки файла значения new_valid и new_errors равны 0 |
| [04. Баланс и ошибки](sql/04_checks.sql) | Сверить число строк, причины ошибок и координаты Kafka | delta = 0, ok = 1, bad_coordinates = 0 |
| [05. Витрины](sql/05_marts.sql) | Раскрыть состояния агрегатов через Merge | Каждая витрина учитывает 108 917 записей и 705 171 918 569 акций |
| [06. Замеры](sql/06_benchmark.sql) | Выполнить шесть запросов, три EXPLAIN, SYSTEM FLUSH LOGS и выборку из system.query_log | Отдельные запуски и медианы семи повторов из последней полной серии benchmark.py |

В файле 03 записаны запросы для последней непустой партии из отчёта. Три INSERT заключены в `/* */`. Их выполняет Airflow. Для показа оставьте эти блоки закрытыми. Сравните счётчики до и после вставок и проверьте результат за окно от 20:20:03.772 до 20:20:30.217 по Москве 26.12.2026. На новом стенде время будет другим. Текущие границы и журнал партий выводятся в начале файла.

## Как устроен проект

| Требование | Файлы |
|---|---|
| Стенд и подключения | [compose.yaml](compose.yaml), [Dockerfile](airflow/Dockerfile), [init.sh](airflow/init.sh), [clickhouse.xml](clickhouse.xml) |
| Набор и регистрация | [Карточка](https://huggingface.co/datasets/mospira/sp500-daily-candles-2025), [CSV](data/sp500-daily-tickers-2025.csv), [выписка](evidence/registry.png) |
| Схема и полная инициализация | [Диаграмма](evidence/architecture.svg), [01_init.sql](sql/01_init.sql) |
| Генератор и оркестрация | [Producer](stream_generator.py), [Watcher](airflow/dags/sp500_kafka_watcher_dag.py), [Callbacks](airflow/dags/sp500_callbacks.py), [ETL](airflow/dags/sp500_incremental_etl_dag.py) |
| Сверка слоёв | [SQL](sql/04_checks.sql), [проверка CSV и групп](verify.py), [протокол](evidence/checks.txt) |
| Измерения | [benchmark.py](benchmark.py), [SQL](sql/06_benchmark.sql), [планы и метрики](measurements/) |
| Результаты | [Скриншоты, Kafka CLI и логи](evidence/) |

Команда `python3 benchmark.py` выполняет прогрев и семь повторов, затем обновляет результаты в measurements. Файл 06 в DBeaver позволяет просмотреть план и время отдельного выполнения. Различия времени и гранул после слияний нормальны. Через 30 дней raw начнёт очищаться, загрузка выполнена 26.12.2026, проверка и замеры в Ubuntu проведены 27.12.2026.

Если после паузы ВМ отстаёт только группа Airflow, проверьте журнал consume_microbatch и дождитесь следующего запуска watcher. Статус success сам по себе не подтверждает LAG = 0. Повторно отправлять CSV не нужно.

При проблемах сначала выполните `docker compose ps -a`, затем `docker compose logs --tail 60 airflow-init airflow-scheduler airflow-triggerer clickhouse kafka`. Проверьте, что свободны порты 18080, 18123, 19000, 38080 и 38123, а оба DAG включены. Помните, что запущенный watcher ждёт постоянно. Для диагностики ETL смотрите отдельные завершённые запуски.
