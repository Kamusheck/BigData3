DROP SCHEMA IF EXISTS lab3 CASCADE;
CREATE SCHEMA lab3;

CREATE TABLE lab3.dim_customer_pets (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    breed TEXT NOT NULL,
    type TEXT NOT NULL
);

CREATE TABLE lab3.dim_customers (
    id INTEGER PRIMARY KEY,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    email TEXT NOT NULL,
    postal_code TEXT,
    country TEXT NOT NULL,
    age INTEGER NOT NULL,
    pet_id INTEGER NOT NULL
);

CREATE TABLE lab3.dim_sellers (
    id INTEGER PRIMARY KEY,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    email TEXT NOT NULL,
    postal_code TEXT,
    country TEXT NOT NULL
);

CREATE TABLE lab3.dim_suppliers (
    id INTEGER PRIMARY KEY,
    address TEXT NOT NULL,
    city TEXT NOT NULL,
    contact TEXT NOT NULL,
    country TEXT NOT NULL,
    email TEXT NOT NULL,
    name TEXT NOT NULL,
    phone TEXT NOT NULL
);

CREATE TABLE lab3.dim_products (
    id INTEGER PRIMARY KEY,
    weight DOUBLE PRECISION NOT NULL,
    color TEXT NOT NULL,
    size TEXT NOT NULL,
    brand TEXT NOT NULL,
    material TEXT NOT NULL,
    description TEXT NOT NULL,
    rating DOUBLE PRECISION NOT NULL,
    reviews INTEGER NOT NULL,
    release_date DATE NOT NULL,
    expiry_date DATE NOT NULL,
    category TEXT NOT NULL,
    name TEXT NOT NULL,
    price DOUBLE PRECISION NOT NULL,
    quantity INTEGER NOT NULL
);

CREATE TABLE lab3.dim_stores (
    id INTEGER PRIMARY KEY,
    city TEXT NOT NULL,
    country TEXT NOT NULL,
    email TEXT NOT NULL,
    location TEXT NOT NULL,
    name TEXT NOT NULL,
    phone TEXT NOT NULL,
    state TEXT
);

CREATE TABLE lab3.fact_sales (
    id INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    date DATE NOT NULL,
    product_id INTEGER NOT NULL,
    quantity INTEGER NOT NULL,
    seller_id INTEGER NOT NULL,
    store_id INTEGER NOT NULL,
    total_price DOUBLE PRECISION NOT NULL,
    pet_category TEXT NOT NULL,
    supplier_id INTEGER NOT NULL
);
