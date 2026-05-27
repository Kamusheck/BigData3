CREATE TABLE dim_customer_pets (
    id    SERIAL NOT NULL PRIMARY KEY,
    name  TEXT   NOT NULL,
    breed TEXT   NOT NULL,
    type  TEXT   NOT NULL
);

CREATE TABLE dim_customers (
    id          SERIAL  NOT NULL PRIMARY KEY,
    first_name  TEXT    NOT NULL,
    last_name   TEXT    NOT NULL,
    email       TEXT    NOT NULL UNIQUE,
    postal_code TEXT,
    country     TEXT    NOT NULL,
    age         INTEGER NOT NULL,
    pet_id      INTEGER REFERENCES dim_customer_pets (id)
);

CREATE TABLE dim_sellers (
    id          SERIAL NOT NULL PRIMARY KEY,
    first_name  TEXT   NOT NULL,
    last_name   TEXT   NOT NULL,
    email       TEXT   NOT NULL UNIQUE,
    postal_code TEXT,
    country     TEXT   NOT NULL
);

CREATE TABLE dim_suppliers (
    id      SERIAL NOT NULL PRIMARY KEY,
    address TEXT   NOT NULL,
    city    TEXT   NOT NULL,
    contact TEXT   NOT NULL,
    country TEXT   NOT NULL,
    email   TEXT   NOT NULL UNIQUE,
    name    TEXT   NOT NULL,
    phone   TEXT   NOT NULL UNIQUE
);

CREATE TABLE dim_products (
    id           SERIAL           NOT NULL PRIMARY KEY,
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
);

CREATE TABLE dim_stores (
    id       SERIAL NOT NULL PRIMARY KEY,
    city     TEXT   NOT NULL,
    country  TEXT   NOT NULL,
    email    TEXT   NOT NULL UNIQUE,
    location TEXT   NOT NULL,
    name     TEXT   NOT NULL,
    phone    TEXT   NOT NULL UNIQUE,
    state    TEXT
);
