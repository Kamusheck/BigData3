from pyspark.sql import SparkSession
from pyspark.sql import functions as F


POSTGRES_URL = "jdbc:postgresql://postgres:5432/postgres"
POSTGRES_PROPERTIES = {
    "user": "postgres",
    "password": "postgres",
    "driver": "org.postgresql.Driver",
}


def build_spark_session():
    return (
        SparkSession.builder.appName("lab2-postgres-to-snowflake")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_postgres_table(spark, table_name):
    return (
        spark.read.format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", table_name)
        .options(**POSTGRES_PROPERTIES)
        .load()
    )


def write_postgres_table(dataframe, table_name):
    (
        dataframe.write.format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", table_name)
        .options(**POSTGRES_PROPERTIES)
        .mode("append")
        .save()
    )


def execute_postgres(spark, statements):
    jvm = spark.sparkContext._gateway.jvm
    class_loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver_class = jvm.java.lang.Class.forName(
        POSTGRES_PROPERTIES["driver"],
        True,
        class_loader,
    )
    driver = driver_class.newInstance()

    properties = jvm.java.util.Properties()
    properties.setProperty("user", POSTGRES_PROPERTIES["user"])
    properties.setProperty("password", POSTGRES_PROPERTIES["password"])

    connection = driver.connect(POSTGRES_URL, properties)
    try:
        statement = connection.createStatement()
        for sql in statements:
            statement.execute(sql)
        statement.close()
    finally:
        connection.close()


def recreate_snowflake_schema(spark):
    execute_postgres(
        spark,
        [
            "DROP TABLE IF EXISTS fact_sales",
            "DROP TABLE IF EXISTS dim_customers",
            "DROP TABLE IF EXISTS dim_customer_pets",
            "DROP TABLE IF EXISTS dim_sellers",
            "DROP TABLE IF EXISTS dim_suppliers",
            "DROP TABLE IF EXISTS dim_products",
            "DROP TABLE IF EXISTS dim_stores",
            """
            CREATE TABLE dim_customer_pets (
                id    INTEGER NOT NULL PRIMARY KEY,
                name  TEXT    NOT NULL,
                breed TEXT    NOT NULL,
                type  TEXT    NOT NULL
            )
            """,
            """
            CREATE TABLE dim_customers (
                id          INTEGER NOT NULL PRIMARY KEY,
                first_name  TEXT    NOT NULL,
                last_name   TEXT    NOT NULL,
                email       TEXT    NOT NULL UNIQUE,
                postal_code TEXT,
                country     TEXT    NOT NULL,
                age         INTEGER NOT NULL,
                pet_id      INTEGER REFERENCES dim_customer_pets (id)
            )
            """,
            """
            CREATE TABLE dim_sellers (
                id          INTEGER NOT NULL PRIMARY KEY,
                first_name  TEXT    NOT NULL,
                last_name   TEXT    NOT NULL,
                email       TEXT    NOT NULL UNIQUE,
                postal_code TEXT,
                country     TEXT    NOT NULL
            )
            """,
            """
            CREATE TABLE dim_suppliers (
                id      INTEGER NOT NULL PRIMARY KEY,
                address TEXT    NOT NULL,
                city    TEXT    NOT NULL,
                contact TEXT    NOT NULL,
                country TEXT    NOT NULL,
                email   TEXT    NOT NULL UNIQUE,
                name    TEXT    NOT NULL,
                phone   TEXT    NOT NULL UNIQUE
            )
            """,
            """
            CREATE TABLE dim_products (
                id           INTEGER          NOT NULL PRIMARY KEY,
                weight       DOUBLE PRECISION NOT NULL,
                color        TEXT             NOT NULL,
                size         TEXT             NOT NULL,
                brand        TEXT             NOT NULL,
                material     TEXT             NOT NULL,
                description  TEXT             NOT NULL,
                rating       DOUBLE PRECISION NOT NULL,
                reviews      INTEGER          NOT NULL,
                release_date DATE             NOT NULL,
                expiry_date  DATE             NOT NULL,
                category     TEXT             NOT NULL,
                name         TEXT             NOT NULL,
                price        DOUBLE PRECISION NOT NULL,
                quantity     INTEGER          NOT NULL
            )
            """,
            """
            CREATE TABLE dim_stores (
                id       INTEGER NOT NULL PRIMARY KEY,
                city     TEXT    NOT NULL,
                country  TEXT    NOT NULL,
                email    TEXT    NOT NULL UNIQUE,
                location TEXT    NOT NULL,
                name     TEXT    NOT NULL,
                phone    TEXT    NOT NULL UNIQUE,
                state    TEXT
            )
            """,
            """
            CREATE TABLE fact_sales (
                id           INTEGER          NOT NULL PRIMARY KEY,
                customer_id  INTEGER          NOT NULL REFERENCES dim_customers (id),
                date         DATE             NOT NULL,
                product_id   INTEGER          NOT NULL REFERENCES dim_products (id),
                quantity     INTEGER          NOT NULL,
                seller_id    INTEGER          NOT NULL REFERENCES dim_sellers (id),
                store_id     INTEGER          NOT NULL REFERENCES dim_stores (id),
                total_price  DOUBLE PRECISION NOT NULL,
                pet_category TEXT             NOT NULL,
                supplier_id  INTEGER          NOT NULL REFERENCES dim_suppliers (id)
            )
            """,
        ],
    )


def build_snowflake_tables(staging):
    batch_size = 1000
    indexed = (
        staging.withColumn(
            "sale_customer_id",
            (
                F.col("sale_customer_id")
                + F.floor((F.col("id") - F.lit(1)) / F.lit(batch_size)) * F.lit(batch_size)
            ).cast("int"),
        )
        .withColumn(
            "sale_seller_id",
            (
                F.col("sale_seller_id")
                + F.floor((F.col("id") - F.lit(1)) / F.lit(batch_size)) * F.lit(batch_size)
            ).cast("int"),
        )
        .withColumn(
            "sale_product_id",
            (
                F.col("sale_product_id")
                + F.floor((F.col("id") - F.lit(1)) / F.lit(batch_size)) * F.lit(batch_size)
            ).cast("int"),
        )
    )

    pets = indexed.select(
        F.col("customer_pet_inner_id").cast("int").alias("id"),
        F.col("customer_pet_name").alias("name"),
        F.col("customer_pet_breed").alias("breed"),
        F.col("customer_pet_type").alias("type"),
    ).dropDuplicates(["id"])

    customers = indexed.select(
        F.col("sale_customer_id").cast("int").alias("id"),
        F.col("customer_first_name").alias("first_name"),
        F.col("customer_last_name").alias("last_name"),
        F.col("customer_email").alias("email"),
        F.col("customer_postal_code").alias("postal_code"),
        F.col("customer_country").alias("country"),
        F.col("customer_age").cast("int").alias("age"),
        F.col("customer_pet_inner_id").cast("int").alias("pet_id"),
    ).dropDuplicates(["id"])

    sellers = indexed.select(
        F.col("sale_seller_id").cast("int").alias("id"),
        F.col("seller_first_name").alias("first_name"),
        F.col("seller_last_name").alias("last_name"),
        F.col("seller_email").alias("email"),
        F.col("seller_postal_code").alias("postal_code"),
        F.col("seller_country").alias("country"),
    ).dropDuplicates(["id"])

    suppliers = indexed.select(
        F.col("supplier_inner_id").cast("int").alias("id"),
        F.col("supplier_address").alias("address"),
        F.col("supplier_city").alias("city"),
        F.col("supplier_contact").alias("contact"),
        F.col("supplier_country").alias("country"),
        F.col("supplier_email").alias("email"),
        F.col("supplier_name").alias("name"),
        F.col("supplier_phone").alias("phone"),
    ).dropDuplicates(["id"])

    products = indexed.select(
        F.col("sale_product_id").cast("int").alias("id"),
        F.col("product_weight").alias("weight"),
        F.col("product_color").alias("color"),
        F.col("product_size").alias("size"),
        F.col("product_brand").alias("brand"),
        F.col("product_material").alias("material"),
        F.col("product_description").alias("description"),
        F.col("product_rating").alias("rating"),
        F.col("product_reviews").cast("int").alias("reviews"),
        F.col("product_release_date").alias("release_date"),
        F.col("product_expiry_date").alias("expiry_date"),
        F.col("product_category").alias("category"),
        F.col("product_name").alias("name"),
        F.col("product_price").alias("price"),
        F.col("product_quantity").cast("int").alias("quantity"),
    ).dropDuplicates(["id"])

    stores = indexed.select(
        F.col("store_inner_id").cast("int").alias("id"),
        F.col("store_city").alias("city"),
        F.col("store_country").alias("country"),
        F.col("store_email").alias("email"),
        F.col("store_location").alias("location"),
        F.col("store_name").alias("name"),
        F.col("store_phone").alias("phone"),
        F.col("store_state").alias("state"),
    ).dropDuplicates(["id"])

    sales = indexed.select(
        F.col("id").cast("int").alias("id"),
        F.col("sale_customer_id").cast("int").alias("customer_id"),
        F.col("sale_date").alias("date"),
        F.col("sale_product_id").cast("int").alias("product_id"),
        F.col("sale_quantity").cast("int").alias("quantity"),
        F.col("sale_seller_id").cast("int").alias("seller_id"),
        F.col("store_inner_id").cast("int").alias("store_id"),
        F.col("sale_total_price").alias("total_price"),
        F.col("pet_category").alias("pet_category"),
        F.col("supplier_inner_id").cast("int").alias("supplier_id"),
    )

    return {
        "dim_customer_pets": pets,
        "dim_customers": customers,
        "dim_sellers": sellers,
        "dim_suppliers": suppliers,
        "dim_products": products,
        "dim_stores": stores,
        "fact_sales": sales,
    }


def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        staging = read_postgres_table(spark, "mock_data")
        recreate_snowflake_schema(spark)

        tables = build_snowflake_tables(staging)
        for table_name in [
            "dim_customer_pets",
            "dim_customers",
            "dim_sellers",
            "dim_suppliers",
            "dim_products",
            "dim_stores",
            "fact_sales",
        ]:
            write_postgres_table(tables[table_name], table_name)
            print(f"Loaded {tables[table_name].count()} rows into {table_name}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
