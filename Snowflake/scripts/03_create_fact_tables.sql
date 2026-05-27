CREATE TABLE fact_sales (
    id           SERIAL           NOT NULL PRIMARY KEY,
    customer_id  INTEGER          NOT NULL REFERENCES dim_customers (id),
    date         DATE             NOT NULL,
    product_id   INTEGER          NOT NULL REFERENCES dim_products (id),
    quantity     INTEGER          NOT NULL,
    seller_id    INTEGER          NOT NULL REFERENCES dim_sellers (id),
    store_id     INTEGER          NOT NULL REFERENCES dim_stores (id),
    total_price  DOUBLE PRECISION NOT NULL,
    pet_category TEXT             NOT NULL,
    supplier_id  INTEGER          NOT NULL REFERENCES dim_suppliers (id)
);
