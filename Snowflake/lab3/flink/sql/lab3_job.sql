SET 'execution.runtime-mode' = 'streaming';
SET 'pipeline.name' = 'lab3-kafka-to-postgres-star';
SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '10 s';

CREATE TABLE kafka_sales_raw (
    external_id STRING,
    customer_first_name STRING,
    customer_last_name STRING,
    customer_age STRING,
    customer_email STRING,
    customer_country STRING,
    customer_postal_code STRING,
    customer_pet_type STRING,
    customer_pet_name STRING,
    customer_pet_breed STRING,
    seller_first_name STRING,
    seller_last_name STRING,
    seller_email STRING,
    seller_country STRING,
    seller_postal_code STRING,
    product_name STRING,
    product_category STRING,
    product_price STRING,
    product_quantity STRING,
    sale_date STRING,
    sale_customer_id STRING,
    sale_seller_id STRING,
    sale_product_id STRING,
    sale_quantity STRING,
    sale_total_price STRING,
    store_name STRING,
    store_location STRING,
    store_city STRING,
    store_state STRING,
    store_country STRING,
    store_phone STRING,
    store_email STRING,
    pet_category STRING,
    product_weight STRING,
    product_color STRING,
    product_size STRING,
    product_brand STRING,
    product_material STRING,
    product_description STRING,
    product_rating STRING,
    product_reviews STRING,
    product_release_date STRING,
    product_expiry_date STRING,
    supplier_name STRING,
    supplier_contact STRING,
    supplier_email STRING,
    supplier_phone STRING,
    supplier_address STRING,
    supplier_city STRING,
    supplier_country STRING,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL
) WITH (
    'connector' = 'kafka',
    'topic' = 'sales-json',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'lab3-flink-consumer',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'false',
    'json.fail-on-missing-field' = 'false'
);

CREATE TEMPORARY VIEW sales_normalized AS
SELECT
    CAST(kafka_offset + 1 AS INT) AS row_id,
    CAST(FLOOR(CAST(kafka_offset AS DOUBLE) / 1000) AS INT) * 1000 AS batch_offset,
    customer_first_name,
    customer_last_name,
    CAST(customer_age AS INT) AS customer_age,
    customer_email,
    customer_country,
    customer_postal_code,
    customer_pet_type,
    customer_pet_name,
    customer_pet_breed,
    seller_first_name,
    seller_last_name,
    seller_email,
    seller_country,
    seller_postal_code,
    product_name,
    product_category,
    CAST(product_price AS DOUBLE) AS product_price,
    CAST(product_quantity AS INT) AS product_quantity,
    TO_DATE(sale_date, 'M/d/yyyy') AS sale_date,
    CAST(sale_customer_id AS INT) AS sale_customer_id,
    CAST(sale_seller_id AS INT) AS sale_seller_id,
    CAST(sale_product_id AS INT) AS sale_product_id,
    CAST(sale_quantity AS INT) AS sale_quantity,
    CAST(sale_total_price AS DOUBLE) AS sale_total_price,
    store_name,
    store_location,
    store_city,
    store_state,
    store_country,
    store_phone,
    store_email,
    pet_category,
    CAST(product_weight AS DOUBLE) AS product_weight,
    product_color,
    product_size,
    product_brand,
    product_material,
    product_description,
    CAST(product_rating AS DOUBLE) AS product_rating,
    CAST(product_reviews AS INT) AS product_reviews,
    TO_DATE(product_release_date, 'M/d/yyyy') AS product_release_date,
    TO_DATE(product_expiry_date, 'M/d/yyyy') AS product_expiry_date,
    supplier_name,
    supplier_contact,
    supplier_email,
    supplier_phone,
    supplier_address,
    supplier_city,
    supplier_country
FROM kafka_sales_raw;

CREATE TABLE dim_customer_pets_sink (
    id INT,
    name STRING,
    breed STRING,
    type STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/lab3?currentSchema=lab3',
    'table-name' = 'dim_customer_pets',
    'username' = 'postgres',
    'password' = 'postgres'
);

CREATE TABLE dim_customers_sink (
    id INT,
    first_name STRING,
    last_name STRING,
    email STRING,
    postal_code STRING,
    country STRING,
    age INT,
    pet_id INT,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/lab3?currentSchema=lab3',
    'table-name' = 'dim_customers',
    'username' = 'postgres',
    'password' = 'postgres'
);

CREATE TABLE dim_sellers_sink (
    id INT,
    first_name STRING,
    last_name STRING,
    email STRING,
    postal_code STRING,
    country STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/lab3?currentSchema=lab3',
    'table-name' = 'dim_sellers',
    'username' = 'postgres',
    'password' = 'postgres'
);

CREATE TABLE dim_suppliers_sink (
    id INT,
    address STRING,
    city STRING,
    contact STRING,
    country STRING,
    email STRING,
    name STRING,
    phone STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/lab3?currentSchema=lab3',
    'table-name' = 'dim_suppliers',
    'username' = 'postgres',
    'password' = 'postgres'
);

CREATE TABLE dim_products_sink (
    id INT,
    weight DOUBLE,
    color STRING,
    size STRING,
    brand STRING,
    material STRING,
    description STRING,
    rating DOUBLE,
    reviews INT,
    release_date DATE,
    expiry_date DATE,
    category STRING,
    name STRING,
    price DOUBLE,
    quantity INT,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/lab3?currentSchema=lab3',
    'table-name' = 'dim_products',
    'username' = 'postgres',
    'password' = 'postgres'
);

CREATE TABLE dim_stores_sink (
    id INT,
    city STRING,
    country STRING,
    email STRING,
    location STRING,
    name STRING,
    phone STRING,
    state STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/lab3?currentSchema=lab3',
    'table-name' = 'dim_stores',
    'username' = 'postgres',
    'password' = 'postgres'
);

CREATE TABLE fact_sales_sink (
    id INT,
    customer_id INT,
    `date` DATE,
    product_id INT,
    quantity INT,
    seller_id INT,
    store_id INT,
    total_price DOUBLE,
    pet_category STRING,
    supplier_id INT,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/lab3?currentSchema=lab3',
    'table-name' = 'fact_sales',
    'username' = 'postgres',
    'password' = 'postgres'
);

EXECUTE STATEMENT SET
BEGIN

INSERT INTO dim_customer_pets_sink
SELECT
    row_id AS id,
    customer_pet_name AS name,
    customer_pet_breed AS breed,
    customer_pet_type AS type
FROM sales_normalized;

INSERT INTO dim_customers_sink
SELECT
    sale_customer_id + batch_offset AS id,
    customer_first_name AS first_name,
    customer_last_name AS last_name,
    customer_email AS email,
    customer_postal_code AS postal_code,
    customer_country AS country,
    customer_age AS age,
    row_id AS pet_id
FROM sales_normalized;

INSERT INTO dim_sellers_sink
SELECT
    sale_seller_id + batch_offset AS id,
    seller_first_name AS first_name,
    seller_last_name AS last_name,
    seller_email AS email,
    seller_postal_code AS postal_code,
    seller_country AS country
FROM sales_normalized;

INSERT INTO dim_suppliers_sink
SELECT
    row_id AS id,
    supplier_address AS address,
    supplier_city AS city,
    supplier_contact AS contact,
    supplier_country AS country,
    supplier_email AS email,
    supplier_name AS name,
    supplier_phone AS phone
FROM sales_normalized;

INSERT INTO dim_products_sink
SELECT
    sale_product_id + batch_offset AS id,
    product_weight AS weight,
    product_color AS color,
    product_size AS size,
    product_brand AS brand,
    product_material AS material,
    product_description AS description,
    product_rating AS rating,
    product_reviews AS reviews,
    product_release_date AS release_date,
    product_expiry_date AS expiry_date,
    product_category AS category,
    product_name AS name,
    product_price AS price,
    product_quantity AS quantity
FROM sales_normalized;

INSERT INTO dim_stores_sink
SELECT
    row_id AS id,
    store_city AS city,
    store_country AS country,
    store_email AS email,
    store_location AS location,
    store_name AS name,
    store_phone AS phone,
    store_state AS state
FROM sales_normalized;

INSERT INTO fact_sales_sink
SELECT
    row_id AS id,
    sale_customer_id + batch_offset AS customer_id,
    sale_date AS `date`,
    sale_product_id + batch_offset AS product_id,
    sale_quantity AS quantity,
    sale_seller_id + batch_offset AS seller_id,
    row_id AS store_id,
    sale_total_price AS total_price,
    pet_category,
    row_id AS supplier_id
FROM sales_normalized;

END;
