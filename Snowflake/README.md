# Лабораторная 2

Тема работы: реализация ETL-пайплайна на Apache Spark с загрузкой исходных данных в PostgreSQL, построением аналитической модели "снежинка" и формированием отчетных витрин в ClickHouse.

Для лабораторной работы №3 по Flink подготовлена отдельная папка: [lab3](./lab3/README.md).

Цель Работы
загрузить 10 CSV-файлов с исходными данными в PostgreSQL;
с помощью Apache Spark преобразовать плоскую staging-таблицу в модель данных "снежинка" в PostgreSQL;
с помощью Apache Spark построить 6 аналитических отчетов и сохранить их в ClickHouse.

## витрины создаются в ClickHouse

- `report_sales_products`
- `report_sales_customers`
- `report_sales_time`
- `report_sales_stores`
- `report_sales_suppliers`
- `report_product_quality`

Spark-джобы:

- [spark/jobs/postgres_to_snowflake.py](./spark/jobs/postgres_to_snowflake.py) строит снежинку/звезду в PostgreSQL из `mock_data`
- [spark/jobs/clickhouse_marts.py](./spark/jobs/clickhouse_marts.py) строит 6 витрин в ClickHouse из снежинки/звезды

## Запуск сервисов


```bash
cd Snowflake
docker compose down -v
docker compose up -d
```


Запуск Spark-джобы для построения снежинки/звезды в PostgreSQL:

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --master local[*] \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.postgresql:postgresql:42.7.3 \
  /opt/project/spark/jobs/postgres_to_snowflake.py
```

Запуск Spark-джобы для построения 6 обязательных витрин в ClickHouse:

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --master local[*] \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.postgresql:postgresql:42.7.3 \
  /opt/project/spark/jobs/clickhouse_marts.py
```


## Подключение к ClickHouse

```text
host: localhost
port: 8123
database: lab2
user: default
password: clickhouse
```

## Проверка результатов

```docker compose exec clickhouse clickhouse-client --password clickhouse --database lab2```
```
SHOW TABLES;
```
```
   ┌─name───────────────────┐
1. │ report_product_quality │
2. │ report_sales_customers │
3. │ report_sales_products  │
4. │ report_sales_stores    │
5. │ report_sales_suppliers │
6. │ report_sales_time      │
   └────────────────────────┘

```

```sql
SELECT count() FROM report_sales_products;
SELECT count() FROM report_sales_customers;
SELECT count() FROM report_sales_time;
SELECT count() FROM report_sales_stores;
SELECT count() FROM report_sales_suppliers;
SELECT count() FROM report_product_quality;
```

```
Query id: b8ef787b-291a-4b57-8baa-f2e43e8cdb36

   ┌─count()─┐
1. │   10000 │
   └─────────┘

1 row in set. Elapsed: 0.007 sec. 


SELECT count()
FROM report_sales_customers

Query id: c3fbac84-3a5e-47a2-bad7-3db809a69b74

   ┌─count()─┐
1. │   10000 │
   └─────────┘

1 row in set. Elapsed: 0.005 sec. 


SELECT count()
FROM report_sales_time

Query id: d4ccc6f1-7c33-4a06-9ece-3096e62e80bf

   ┌─count()─┐
1. │      12 │
   └─────────┘

1 row in set. Elapsed: 0.007 sec. 


SELECT count()
FROM report_sales_stores

Query id: a1ff74a6-d413-48c9-82fd-633eedaefff7

   ┌─count()─┐
1. │   10000 │
   └─────────┘

1 row in set. Elapsed: 0.006 sec. 


SELECT count()
FROM report_sales_suppliers

Query id: 5c2e0130-ae0d-4b12-acad-30b7adaa3bbe

   ┌─count()─┐
1. │   10000 │
   └─────────┘

1 row in set. Elapsed: 0.008 sec. 


SELECT count()
FROM report_product_quality

Query id: 979d3e63-43b9-4b61-b12d-db8eccdb6287

   ┌─count()─┐
1. │   10000 │
   └─────────┘

1 row in set. Elapsed: 0.008 sec. 

61dc9e5374a3 :)

```
