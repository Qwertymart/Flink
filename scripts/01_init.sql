-- 1. Клиенты
CREATE TABLE dim_customers (
    customer_id INT PRIMARY KEY,
    first_name VARCHAR(255),
    last_name VARCHAR(255),
    age INT,
    email VARCHAR(255),
    country VARCHAR(255),
    postal_code VARCHAR(100),
    pet_type VARCHAR(100),
    pet_name VARCHAR(100),
    pet_breed VARCHAR(255)
);

-- 2. Продавцы
CREATE TABLE dim_sellers (
    seller_id INT PRIMARY KEY,
    first_name VARCHAR(255),
    last_name VARCHAR(255),
    email VARCHAR(255),
    country VARCHAR(255),
    postal_code VARCHAR(100)
);

-- 3. Товары 
CREATE TABLE dim_products (
    product_id INT PRIMARY KEY,
    product_name VARCHAR(255),
    category VARCHAR(255),
    pet_category VARCHAR(255),
    price FLOAT,
    weight FLOAT,
    color VARCHAR(100),
    size VARCHAR(100),
    brand VARCHAR(255),
    material VARCHAR(255),
    rating FLOAT,
    reviews INT,
    release_date VARCHAR(100),
    expiry_date VARCHAR(100),
    description TEXT
);

-- 4. Поставщики
CREATE TABLE dim_suppliers (
    supplier_name VARCHAR(255) PRIMARY KEY,
    contact_person VARCHAR(255),
    email VARCHAR(255),
    phone VARCHAR(100),
    address VARCHAR(255),
    city VARCHAR(255),
    country VARCHAR(255)
);

-- 5. Магазины
CREATE TABLE dim_stores (
    store_name VARCHAR(255) PRIMARY KEY,
    location VARCHAR(255),
    city VARCHAR(255),
    state VARCHAR(255),
    country VARCHAR(255),
    phone VARCHAR(100),
    email VARCHAR(255)
);

-- 6. Продажи 
CREATE TABLE fact_sales (
    sale_id INT PRIMARY KEY, 
    sale_date VARCHAR(100),
    customer_id INT,
    product_id INT,
    seller_id INT, 
    supplier_name VARCHAR(255), 
    store_name VARCHAR(255), 
    quantity INT,
    total_price FLOAT
);