SET 'execution.runtime-mode' = 'streaming';
SET 'execution.attached' = 'false';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '10s';

-- источник из кафки
CREATE TABLE kafka_source (
    id INT,
    customer_first_name STRING, 
    customer_last_name STRING, 
    customer_age INT, 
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
    product_price FLOAT, 
    product_quantity INT,
    sale_date STRING, 
    sale_customer_id INT, 
    sale_seller_id INT, 
    sale_product_id INT, 
    sale_quantity INT, 
    sale_total_price FLOAT,
    store_name STRING, 
    store_location STRING, 
    store_city STRING, 
    store_state STRING, 
    store_country STRING, 
    store_phone STRING, 
    store_email STRING,
    pet_category STRING, 
    product_weight FLOAT, 
    product_color STRING, 
    product_size STRING, 
    product_brand STRING, 
    product_material STRING,
    product_description STRING, 
    product_rating FLOAT, 
    product_reviews INT, 
    product_release_date STRING, 
    product_expiry_date STRING,
    supplier_name STRING, 
    supplier_contact STRING, 
    supplier_email STRING, 
    supplier_phone STRING, 
    supplier_address STRING, 
    supplier_city STRING, 
    supplier_country STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'raw_data',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink_etl_job_v1',
    'properties.auto.offset.reset' = 'earliest',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true',
    'scan.startup.mode' = 'earliest-offset'
);

-- приемники в постгре
CREATE TABLE sink_customers (
    customer_id INT,
    first_name STRING,
    last_name STRING,
    age INT,
    email STRING,
    country STRING,
    postal_code STRING,
    pet_type STRING,
    pet_name STRING,
    pet_breed STRING,
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/pet_analytics',
    'table-name' = 'dim_customers',
    'username' = 'postgres',
    'password' = 'password'
);

CREATE TABLE sink_sellers (
    seller_id INT,
    first_name STRING,
    last_name STRING,
    email STRING,
    country STRING,
    postal_code STRING,
    PRIMARY KEY (seller_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/pet_analytics',
    'table-name' = 'dim_sellers',
    'username' = 'postgres',
    'password' = 'password'
);

CREATE TABLE sink_products (
    product_id INT,
    product_name STRING,
    category STRING,
    pet_category STRING,
    price FLOAT,
    weight FLOAT,
    color STRING,
    size STRING,
    brand STRING,
    material STRING,
    rating FLOAT,
    reviews INT,
    release_date STRING,
    expiry_date STRING,
    description STRING,
    PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/pet_analytics',
    'table-name' = 'dim_products',
    'username' = 'postgres',
    'password' = 'password'
);

CREATE TABLE sink_stores (
    store_name STRING,
    location STRING,
    city STRING,
    state STRING,
    country STRING,
    phone STRING,
    email STRING,
    PRIMARY KEY (store_name) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/pet_analytics',
    'table-name' = 'dim_stores',
    'username' = 'postgres',
    'password' = 'password'
);

CREATE TABLE sink_suppliers (
    supplier_name STRING,
    contact_person STRING,
    email STRING,
    phone STRING,
    address STRING,
    city STRING,
    country STRING,
    PRIMARY KEY (supplier_name) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/pet_analytics',
    'table-name' = 'dim_suppliers',
    'username' = 'postgres',
    'password' = 'password'
);

CREATE TABLE sink_fact_sales (
    sale_id INT,
    sale_date STRING,
    customer_id INT,
    product_id INT,
    seller_id INT,
    supplier_name STRING,
    store_name STRING,
    quantity INT,
    total_price FLOAT,
    PRIMARY KEY (sale_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/pet_analytics',
    'table-name' = 'fact_sales',
    'username' = 'postgres',
    'password' = 'password'
);

-- вставка данных, можно объеденить в одну джобу(я закомментил это для наглядности). В данном случае
-- мы тратим больше ресурсов на чтение одних и тех же данных из кафки 6 раз
-- BEGIN STATEMENT SET;

INSERT INTO sink_customers
SELECT sale_customer_id, customer_first_name, customer_last_name, customer_age, customer_email, customer_country, customer_postal_code, customer_pet_type, customer_pet_name, customer_pet_breed
FROM kafka_source
WHERE sale_customer_id IS NOT NULL;

INSERT INTO sink_sellers
SELECT sale_seller_id, seller_first_name, seller_last_name, seller_email, seller_country, seller_postal_code
FROM kafka_source
WHERE sale_seller_id IS NOT NULL;

INSERT INTO sink_products
SELECT sale_product_id, product_name, product_category, pet_category, product_price, product_weight, product_color, product_size, product_brand, product_material, product_rating, product_reviews, product_release_date, product_expiry_date, product_description
FROM kafka_source
WHERE sale_product_id IS NOT NULL;

INSERT INTO sink_stores
SELECT store_name, store_location, store_city, store_state, store_country, store_phone, store_email
FROM kafka_source
WHERE store_name IS NOT NULL;

INSERT INTO sink_suppliers
SELECT supplier_name, supplier_contact, supplier_email, supplier_phone, supplier_address, supplier_city, supplier_country
FROM kafka_source
WHERE supplier_name IS NOT NULL;

INSERT INTO sink_fact_sales
SELECT id, sale_date, sale_customer_id, sale_product_id, sale_seller_id, supplier_name, store_name, sale_quantity, sale_total_price
FROM kafka_source
WHERE id IS NOT NULL;

-- END;