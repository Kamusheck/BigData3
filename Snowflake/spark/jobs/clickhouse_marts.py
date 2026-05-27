import json
import math
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


POSTGRES_URL = "jdbc:postgresql://postgres:5432/postgres"
POSTGRES_PROPERTIES = {
    "user": "postgres",
    "password": "postgres",
    "driver": "org.postgresql.Driver",
}

CLICKHOUSE_HTTP_URL = "http://clickhouse:8123/"
CLICKHOUSE_USER = "default"
CLICKHOUSE_PASSWORD = "clickhouse"
CLICKHOUSE_DATABASE = "lab2"

CLICKHOUSE_TABLES = {
    "report_sales_products": {
        "order_by": "product_id",
        "schema": """
            product_id Int64,
            product_name String,
            product_category String,
            total_revenue Float64,
            total_quantity_sold Int64,
            sales_count Int64,
            avg_rating Float64,
            reviews_count Int64,
            category_revenue Float64,
            sales_rank Int64
        """,
    },
    "report_sales_customers": {
        "order_by": "customer_id",
        "schema": """
            customer_id Int64,
            customer_name String,
            customer_country String,
            total_spent Float64,
            orders_count Int64,
            avg_check Float64,
            customers_in_country Int64,
            customer_rank Int64
        """,
    },
    "report_sales_time": {
        "order_by": "sale_year, sale_month",
        "schema": """
            sale_year Int32,
            sale_month Int32,
            total_revenue Float64,
            orders_count Int64,
            avg_order_size Float64,
            previous_month_revenue Nullable(Float64),
            revenue_delta Nullable(Float64)
        """,
    },
    "report_sales_stores": {
        "order_by": "store_id",
        "schema": """
            store_id Int64,
            store_name String,
            store_city String,
            store_country String,
            total_revenue Float64,
            orders_count Int64,
            avg_check Float64,
            store_rank Int64
        """,
    },
    "report_sales_suppliers": {
        "order_by": "supplier_id",
        "schema": """
            supplier_id Int64,
            supplier_name String,
            supplier_country String,
            total_revenue Float64,
            avg_product_price Float64,
            orders_count Int64,
            suppliers_in_country Int64,
            supplier_rank Int64
        """,
    },
    "report_product_quality": {
        "order_by": "product_id",
        "schema": """
            product_id Int64,
            product_name String,
            product_rating Float64,
            reviews_count Int64,
            total_quantity_sold Int64,
            total_revenue Float64,
            corr_rating_sales Nullable(Float64),
            best_rating_rank Int64,
            worst_rating_rank Int64,
            reviews_rank Int64
        """,
    },
}


def read_table(spark: SparkSession, table_name: str):
    return (
        spark.read.format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", table_name)
        .option("user", POSTGRES_PROPERTIES["user"])
        .option("password", POSTGRES_PROPERTIES["password"])
        .option("driver", POSTGRES_PROPERTIES["driver"])
        .load()
    )


def clickhouse_request(query: str, body=None, database=CLICKHOUSE_DATABASE):
    params_data = {
        "user": CLICKHOUSE_USER,
        "password": CLICKHOUSE_PASSWORD,
        "query": query,
    }
    if database:
        params_data["database"] = database

    params = urllib.parse.urlencode(params_data)
    request = urllib.request.Request(
        f"{CLICKHOUSE_HTTP_URL}?{params}",
        data=body if body is not None else b"",
        method="POST",
    )

    for attempt in range(1, 31):
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            details = error.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"ClickHouse query failed: {details}") from error
        except urllib.error.URLError:
            if attempt == 30:
                raise
            time.sleep(1)


def normalize_value(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def write_clickhouse(df, table_name: str):
    table = CLICKHOUSE_TABLES[table_name]
    clickhouse_request(f"CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DATABASE}", database=None)
    clickhouse_request(f"DROP TABLE IF EXISTS {table_name}")
    clickhouse_request(
        f"""
        CREATE TABLE {table_name} (
            {table["schema"]}
        )
        ENGINE = MergeTree()
        ORDER BY ({table["order_by"]})
        """
    )

    rows = []
    for row in df.collect():
        rows.append(
            json.dumps(
                {key: normalize_value(value) for key, value in row.asDict().items()},
                ensure_ascii=False,
            )
        )

    if rows:
        body = ("\n".join(rows) + "\n").encode("utf-8")
        clickhouse_request(f"INSERT INTO {table_name} FORMAT JSONEachRow", body)


def main():
    spark = (
        SparkSession.builder.appName("lab2-clickhouse-marts")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    fact_sales = read_table(spark, "fact_sales")
    dim_customers = read_table(spark, "dim_customers")
    dim_products = read_table(spark, "dim_products")
    dim_stores = read_table(spark, "dim_stores")
    dim_suppliers = read_table(spark, "dim_suppliers")

    sales = (
        fact_sales.alias("f")
        .join(dim_customers.alias("c"), F.col("f.customer_id") == F.col("c.id"), "inner")
        .join(dim_products.alias("p"), F.col("f.product_id") == F.col("p.id"), "inner")
        .join(dim_stores.alias("st"), F.col("f.store_id") == F.col("st.id"), "inner")
        .join(dim_suppliers.alias("sp"), F.col("f.supplier_id") == F.col("sp.id"), "inner")
        .select(
            F.col("f.id").alias("sale_id"),
            F.col("f.date").alias("sale_date"),
            F.col("f.quantity").alias("sale_quantity"),
            F.col("f.total_price").alias("sale_total_price"),
            F.col("f.pet_category"),
            F.col("c.id").alias("customer_id"),
            F.concat_ws(" ", F.col("c.first_name"), F.col("c.last_name")).alias("customer_name"),
            F.col("c.country").alias("customer_country"),
            F.col("p.id").alias("product_id"),
            F.col("p.name").alias("product_name"),
            F.col("p.category").alias("product_category"),
            F.col("p.price").alias("product_price"),
            F.col("p.rating").alias("product_rating"),
            F.col("p.reviews").alias("product_reviews"),
            F.col("st.id").alias("store_id"),
            F.col("st.name").alias("store_name"),
            F.col("st.city").alias("store_city"),
            F.col("st.country").alias("store_country"),
            F.col("sp.id").alias("supplier_id"),
            F.col("sp.name").alias("supplier_name"),
            F.col("sp.country").alias("supplier_country"),
        )
    )

    product_window = Window.orderBy(F.desc("total_quantity_sold"), F.desc("total_revenue"))
    customer_window = Window.orderBy(F.desc("total_spent"))
    store_window = Window.orderBy(F.desc("total_revenue"))
    supplier_window = Window.orderBy(F.desc("total_revenue"))
    best_rating_window = Window.orderBy(F.desc("product_rating"), F.desc("reviews_count"))
    worst_rating_window = Window.orderBy(F.asc("product_rating"), F.desc("reviews_count"))

    product_mart = (
        sales.groupBy("product_id", "product_name", "product_category")
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.sum("sale_quantity").alias("total_quantity_sold"),
            F.countDistinct("sale_id").alias("sales_count"),
            F.avg("product_rating").alias("avg_rating"),
            F.max("product_reviews").alias("reviews_count"),
        )
        .withColumn(
            "category_revenue",
            F.sum("total_revenue").over(Window.partitionBy("product_category")),
        )
        .withColumn("sales_rank", F.row_number().over(product_window))
        .orderBy("sales_rank")
    )

    customer_mart = (
        sales.groupBy("customer_id", "customer_name", "customer_country")
        .agg(
            F.sum("sale_total_price").alias("total_spent"),
            F.countDistinct("sale_id").alias("orders_count"),
            F.avg("sale_total_price").alias("avg_check"),
        )
        .withColumn(
            "customers_in_country",
            F.count("*").over(Window.partitionBy("customer_country")),
        )
        .withColumn("customer_rank", F.row_number().over(customer_window))
        .orderBy("customer_rank")
    )

    time_mart = (
        sales.withColumn("sale_year", F.year("sale_date"))
        .withColumn("sale_month", F.month("sale_date"))
        .groupBy("sale_year", "sale_month")
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.countDistinct("sale_id").alias("orders_count"),
            F.avg("sale_total_price").alias("avg_order_size"),
        )
        .withColumn(
            "previous_month_revenue",
            F.lag("total_revenue").over(Window.orderBy("sale_year", "sale_month")),
        )
        .withColumn("revenue_delta", F.col("total_revenue") - F.col("previous_month_revenue"))
        .orderBy("sale_year", "sale_month")
    )

    store_mart = (
        sales.groupBy("store_id", "store_name", "store_city", "store_country")
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.countDistinct("sale_id").alias("orders_count"),
            F.avg("sale_total_price").alias("avg_check"),
        )
        .withColumn("store_rank", F.row_number().over(store_window))
        .orderBy("store_rank")
    )

    supplier_mart = (
        sales.groupBy("supplier_id", "supplier_name", "supplier_country")
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.avg("product_price").alias("avg_product_price"),
            F.countDistinct("sale_id").alias("orders_count"),
        )
        .withColumn(
            "suppliers_in_country",
            F.count("*").over(Window.partitionBy("supplier_country")),
        )
        .withColumn("supplier_rank", F.row_number().over(supplier_window))
        .orderBy("supplier_rank")
    )

    corr_value = sales.select(F.corr("product_rating", "sale_quantity").alias("corr_rating_sales"))

    product_quality_mart = (
        sales.groupBy("product_id", "product_name")
        .agg(
            F.avg("product_rating").alias("product_rating"),
            F.max("product_reviews").alias("reviews_count"),
            F.sum("sale_quantity").alias("total_quantity_sold"),
            F.sum("sale_total_price").alias("total_revenue"),
        )
        .crossJoin(corr_value)
        .withColumn("best_rating_rank", F.row_number().over(best_rating_window))
        .withColumn("worst_rating_rank", F.row_number().over(worst_rating_window))
        .withColumn("reviews_rank", F.row_number().over(Window.orderBy(F.desc("reviews_count"))))
        .orderBy("best_rating_rank")
    )

    write_clickhouse(product_mart, "report_sales_products")
    write_clickhouse(customer_mart, "report_sales_customers")
    write_clickhouse(time_mart, "report_sales_time")
    write_clickhouse(store_mart, "report_sales_stores")
    write_clickhouse(supplier_mart, "report_sales_suppliers")
    write_clickhouse(product_quality_mart, "report_product_quality")

    spark.stop()


if __name__ == "__main__":
    main()
