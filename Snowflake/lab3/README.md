# BigDataFlink

Лабораторная работа N3 по дисциплине "Анализ больших данных".

Тема работы: streaming processing с помощью Apache Flink.

## Цель Работы

Реализовать потоковый ETL-пайплайн:

- прочитать исходные CSV-файлы из `../data/`;
- преобразовать каждую строку CSV в JSON-сообщение;
- отправить JSON-сообщения в Kafka topic;
- прочитать Kafka topic во Flink в streaming-режиме;
- преобразовать поток сообщений в модель данных "звезда";
- сохранить результат в PostgreSQL.

## Архитектура


Producer отправляет строки в Kafka по одной с небольшой задержкой `0.02` секунды. Flink job запускается отдельно, слушает Kafka topic `sales-json` и обрабатывает каждое сообщение как отдельное событие потока.

Используемые сервисы:

| Сервис | Назначение | Порт |
|---|---|---|
| PostgreSQL | Хранение итоговой модели "звезда" | `5433` |
| Kafka | Хранение входного stream topic `sales-json` | `9094` |
| Kafka init | Создание topic `sales-json` | внутри Docker |
| Flink JobManager | Управление Flink job | `8081` |
| Flink TaskManager | Выполнение streaming job | внутри Docker |
| producer | Отправка CSV-строк в Kafka в формате JSON | запускается отдельно |

## Структура Проекта

Snowflake/lab3

```text
docker-compose.yml                 инфраструктура PostgreSQL, Kafka, Flink и producer
postgres/init/01_init_lab3.sql      DDL итоговой модели "звезда" в PostgreSQL
producer/send_csv_to_kafka.py       приложение отправки CSV -> JSON -> Kafka
producer/requirements.txt           зависимости producer
flink/Dockerfile                    образ PyFlink
flink/requirements.txt              зависимости Flink job
flink/jobs/sales_to_star.py         Flink streaming job: Kafka JSON -> PostgreSQL
```

## Модель Данных

В PostgreSQL создается схема `lab3` со следующими таблицами:

| Таблица | Назначение |
|---|---|
| `dim_customer_pets` | Измерение питомцев покупателей |
| `dim_customers` | Измерение покупателей |
| `dim_sellers` | Измерение продавцов |
| `dim_suppliers` | Измерение поставщиков |
| `dim_products` | Измерение товаров |
| `dim_stores` | Измерение магазинов |
| `fact_sales` | Фактовая таблица продаж |

Так как в исходных CSV нет внутренних surrogate key из лабораторной 2, producer добавляет в каждое JSON-сообщение служебные поля `row_id` и `batch_offset`, а Flink использует их для построения ключей:

- `row_id` = порядковый номер отправленного CSV-сообщения;
- `batch_offset = floor((row_id - 1) / 1000) * 1000`;
- `customer_id = sale_customer_id + batch_offset`;
- `seller_id = sale_seller_id + batch_offset`;
- `product_id = sale_product_id + batch_offset`;
- `store_id`, `supplier_id`, `pet_id`, `fact_sales.id` = `row_id`.

## Запуск


```bash
cd Snowflake/lab3
```

Поднять инфраструктуру без producer:

```bash
docker compose down -v
docker compose up --build -d
```

Проверка, что Kafka topic создан(у меня с этим были проблемы, поэтому включу команду):

```bash
docker compose logs kafka-init
```

Ожидаемый результат(может появиться где то в середине вывода):

```text
Created topic sales-json.
```

Проверика зависимости Flink(можно пропустить):

```bash
docker compose exec jobmanager python3 -c "from pyflink.datastream.connectors.kafka import KafkaSource; print('KafkaSource OK')"
docker compose exec jobmanager python3 -c "import psycopg2; print('psycopg2 OK')"
```

Запустить Flink streaming job:

```bash
docker compose exec jobmanager flink run -d -py /opt/flink/jobs/sales_to_star.py
```

Ожидаемый результат:

```text
Job has been submitted with JobID ...
```

После запуска Flink job отдельно запустить producer:

```bash
docker compose --profile jobs run --rm producer
```

Producer читает 10 CSV-файлов, преобразует строки в JSON и отправляет 10000 сообщений в Kafka topic `sales-json`.

Ожидаемый результат:

```text
Finished sending 10000 messages to Kafka topic sales-json
```

Flink Web UI:

```text
http://localhost:8081
```

## PostgreSQL

Параметры подключения:

| Параметр | Значение |
|---|---|
| Host | `localhost` |
| Port | `5433` |
| Database | `lab3` |
| User | `postgres` |
| Password | `postgres` |
| Schema | `lab3` |

Проверка количества строк в фактовой таблице:

```bash
docker compose exec postgres psql -U postgres -d lab3 -c "SELECT count(*) FROM lab3.fact_sales;"
```

Фактический результат:

```text
 count
-------
 10000
(1 row)
```

Проверка количества строк во всех таблицах модели "звезда":

```bash
docker compose exec postgres psql -U postgres -d lab3 -c "
SELECT 'dim_customer_pets' AS table_name, count(*) FROM lab3.dim_customer_pets
UNION ALL SELECT 'dim_customers', count(*) FROM lab3.dim_customers
UNION ALL SELECT 'dim_sellers', count(*) FROM lab3.dim_sellers
UNION ALL SELECT 'dim_suppliers', count(*) FROM lab3.dim_suppliers
UNION ALL SELECT 'dim_products', count(*) FROM lab3.dim_products
UNION ALL SELECT 'dim_stores', count(*) FROM lab3.dim_stores
UNION ALL SELECT 'fact_sales', count(*) FROM lab3.fact_sales
ORDER BY table_name;
"
```

Фактический результат:

```text
    table_name     | count
-------------------+-------
 dim_customer_pets | 10000
 dim_customers     | 10000
 dim_products      | 10000
 dim_sellers       | 10000
 dim_stores        | 10000
 dim_suppliers     | 10000
 fact_sales        | 10000
(7 rows)
```

Проверка первых строк фактовой таблицы:

```bash
docker compose exec postgres psql -U postgres -d lab3 -c "SELECT * FROM lab3.fact_sales ORDER BY id LIMIT 5;"
```

Фактический результат:

```text
 id | customer_id |    date    | product_id | quantity | seller_id | store_id | total_price | pet_category | supplier_id
----+-------------+------------+------------+----------+-----------+----------+-------------+--------------+-------------
  1 |           1 | 2021-05-14 |          1 |        4 |         1 |        1 |       487.7 | Cats         |           1
  2 |           2 | 2021-11-13 |          2 |       10 |         2 |        2 |      484.61 | Cats         |           2
  3 |           3 | 2021-12-04 |          3 |        9 |         3 |        3 |      144.24 | Fish         |           3
  4 |           4 | 2021-08-10 |          4 |        4 |         4 |        4 |      441.09 | Fish         |           4
  5 |           5 | 2021-02-04 |          5 |        6 |         5 |        5 |       72.27 | Reptiles     |           5
(5 rows)
```

## Проверка Streaming-Режима

Для демонстрации streaming processing producer запускается отдельно от инфраструктуры и Flink job:

```bash
docker compose up --build -d
docker compose exec jobmanager flink run -d -py /opt/flink/jobs/sales_to_star.py
docker compose --profile jobs run --rm producer
```

Во время работы producer можно несколько раз выполнить запрос:

```bash
docker compose exec postgres psql -U postgres -d lab3 -c "SELECT count(*) FROM lab3.fact_sales;"
```

Количество строк в `fact_sales` будет расти постепенно, потому что producer отправляет сообщения в Kafka построчно, а Flink job обрабатывает каждое сообщение отдельно.

## Повторный Запуск

Полностью воспроизвести лабораторную работу с чистыми данными:

```bash
docker compose down -v
docker compose up --build -d
docker compose exec jobmanager flink run -d -py /opt/flink/jobs/sales_to_star.py
docker compose --profile jobs run --rm producer
```

Если инфраструктура уже поднята и нужно только заново отправить сообщения в Kafka:

```bash
docker compose build --no-cache producer
docker compose --profile jobs run --rm producer
```

## Итог

В результате реализован потоковый ETL-пайплайн:

```text
CSV files -> JSON messages -> Kafka -> Apache Flink streaming job -> PostgreSQL star schema
```

Итоговая проверка показала, что в PostgreSQL загружено 10000 продаж и заполнены все таблицы модели "звезда".
