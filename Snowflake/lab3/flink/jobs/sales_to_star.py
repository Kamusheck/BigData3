import json
import os
import traceback
from datetime import datetime

import psycopg2
from pyflink.common import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource


KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sales-json")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "lab3-pyflink-consumer")

PG_HOST = os.getenv("PG_HOST", "postgres")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "lab3")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD", "postgres")


def to_int(value):
    return int(value) if value not in (None, "") else None


def to_float(value):
    return float(value) if value not in (None, "") else None


def to_date(value):
    if value in (None, ""):
        return None
    return datetime.strptime(value, "%m/%d/%Y").date()


class StarSchemaWriter:
    def __init__(self):
        self.connection = None

    def connect(self):
        if self.connection is None or self.connection.closed:
            self.connection = psycopg2.connect(
                host=PG_HOST,
                port=PG_PORT,
                dbname=PG_DB,
                user=PG_USER,
                password=PG_PASSWORD,
            )
            self.connection.autocommit = False
        return self.connection

    def write(self, value):
        row = json.loads(value)
        row_id = to_int(row["row_id"])
        batch_offset = to_int(row["batch_offset"])

        customer_id = to_int(row["sale_customer_id"]) + batch_offset
        seller_id = to_int(row["sale_seller_id"]) + batch_offset
        product_id = to_int(row["sale_product_id"]) + batch_offset

        connection = self.connect()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO lab3.dim_customer_pets (id, name, breed, type)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        name = EXCLUDED.name,
                        breed = EXCLUDED.breed,
                        type = EXCLUDED.type
                    """,
                    (
                        row_id,
                        row["customer_pet_name"],
                        row["customer_pet_breed"],
                        row["customer_pet_type"],
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO lab3.dim_customers (
                        id, first_name, last_name, email, postal_code, country, age, pet_id
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        first_name = EXCLUDED.first_name,
                        last_name = EXCLUDED.last_name,
                        email = EXCLUDED.email,
                        postal_code = EXCLUDED.postal_code,
                        country = EXCLUDED.country,
                        age = EXCLUDED.age,
                        pet_id = EXCLUDED.pet_id
                    """,
                    (
                        customer_id,
                        row["customer_first_name"],
                        row["customer_last_name"],
                        row["customer_email"],
                        row["customer_postal_code"],
                        row["customer_country"],
                        to_int(row["customer_age"]),
                        row_id,
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO lab3.dim_sellers (
                        id, first_name, last_name, email, postal_code, country
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        first_name = EXCLUDED.first_name,
                        last_name = EXCLUDED.last_name,
                        email = EXCLUDED.email,
                        postal_code = EXCLUDED.postal_code,
                        country = EXCLUDED.country
                    """,
                    (
                        seller_id,
                        row["seller_first_name"],
                        row["seller_last_name"],
                        row["seller_email"],
                        row["seller_postal_code"],
                        row["seller_country"],
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO lab3.dim_suppliers (
                        id, address, city, contact, country, email, name, phone
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        address = EXCLUDED.address,
                        city = EXCLUDED.city,
                        contact = EXCLUDED.contact,
                        country = EXCLUDED.country,
                        email = EXCLUDED.email,
                        name = EXCLUDED.name,
                        phone = EXCLUDED.phone
                    """,
                    (
                        row_id,
                        row["supplier_address"],
                        row["supplier_city"],
                        row["supplier_contact"],
                        row["supplier_country"],
                        row["supplier_email"],
                        row["supplier_name"],
                        row["supplier_phone"],
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO lab3.dim_products (
                        id, weight, color, size, brand, material, description, rating,
                        reviews, release_date, expiry_date, category, name, price, quantity
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        weight = EXCLUDED.weight,
                        color = EXCLUDED.color,
                        size = EXCLUDED.size,
                        brand = EXCLUDED.brand,
                        material = EXCLUDED.material,
                        description = EXCLUDED.description,
                        rating = EXCLUDED.rating,
                        reviews = EXCLUDED.reviews,
                        release_date = EXCLUDED.release_date,
                        expiry_date = EXCLUDED.expiry_date,
                        category = EXCLUDED.category,
                        name = EXCLUDED.name,
                        price = EXCLUDED.price,
                        quantity = EXCLUDED.quantity
                    """,
                    (
                        product_id,
                        to_float(row["product_weight"]),
                        row["product_color"],
                        row["product_size"],
                        row["product_brand"],
                        row["product_material"],
                        row["product_description"],
                        to_float(row["product_rating"]),
                        to_int(row["product_reviews"]),
                        to_date(row["product_release_date"]),
                        to_date(row["product_expiry_date"]),
                        row["product_category"],
                        row["product_name"],
                        to_float(row["product_price"]),
                        to_int(row["product_quantity"]),
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO lab3.dim_stores (
                        id, city, country, email, location, name, phone, state
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        city = EXCLUDED.city,
                        country = EXCLUDED.country,
                        email = EXCLUDED.email,
                        location = EXCLUDED.location,
                        name = EXCLUDED.name,
                        phone = EXCLUDED.phone,
                        state = EXCLUDED.state
                    """,
                    (
                        row_id,
                        row["store_city"],
                        row["store_country"],
                        row["store_email"],
                        row["store_location"],
                        row["store_name"],
                        row["store_phone"],
                        row["store_state"],
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO lab3.fact_sales (
                        id, customer_id, date, product_id, quantity, seller_id,
                        store_id, total_price, pet_category, supplier_id
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        customer_id = EXCLUDED.customer_id,
                        date = EXCLUDED.date,
                        product_id = EXCLUDED.product_id,
                        quantity = EXCLUDED.quantity,
                        seller_id = EXCLUDED.seller_id,
                        store_id = EXCLUDED.store_id,
                        total_price = EXCLUDED.total_price,
                        pet_category = EXCLUDED.pet_category,
                        supplier_id = EXCLUDED.supplier_id
                    """,
                    (
                        row_id,
                        customer_id,
                        to_date(row["sale_date"]),
                        product_id,
                        to_int(row["sale_quantity"]),
                        seller_id,
                        row_id,
                        to_float(row["sale_total_price"]),
                        row["pet_category"],
                        row_id,
                    ),
                )
            connection.commit()
            return f"loaded row_id={row_id}"
        except Exception:
            connection.rollback()
            error = traceback.format_exc()
            print(error, flush=True)
            raise


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(KAFKA_GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    stream = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "sales-json-source",
    )

    writer = StarSchemaWriter()
    stream.map(lambda value: writer.write(value)).print()

    env.execute("lab3-kafka-to-postgres-star")


if __name__ == "__main__":
    main()
