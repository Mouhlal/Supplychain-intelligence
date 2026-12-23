BEGIN;

-- ==========================================
-- 1. Customers
-- ==========================================

CREATE TABLE IF NOT EXISTS transactional.customers (
    customer_id VARCHAR(64) PRIMARY KEY,
    customer_unique_id VARCHAR(64) NOT NULL,
    customer_zip_code_prefix VARCHAR(10),
    customer_city VARCHAR(100),
    customer_state VARCHAR(2)
);


-- ==========================================
-- 2. Products
-- ==========================================

CREATE TABLE IF NOT EXISTS transactional.products (
    product_id VARCHAR(64) PRIMARY KEY,
    product_category_name VARCHAR(100),
    product_name_lenght INTEGER,
    product_description_lenght INTEGER,
    product_photos_qty INTEGER,
    product_weight_g DOUBLE PRECISION,
    product_length_cm DOUBLE PRECISION,
    product_height_cm DOUBLE PRECISION,
    product_width_cm DOUBLE PRECISION
);


-- ==========================================
-- 3. Sellers
-- ==========================================

CREATE TABLE IF NOT EXISTS transactional.sellers (
    seller_id VARCHAR(64) PRIMARY KEY,
    seller_zip_code_prefix VARCHAR(10),
    seller_city VARCHAR(100),
    seller_state VARCHAR(2)
);


-- ==========================================
-- 4. Orders
-- ==========================================

CREATE TABLE IF NOT EXISTS transactional.orders (
    order_id VARCHAR(64) PRIMARY KEY,

    customer_id VARCHAR(64) NOT NULL
        REFERENCES transactional.customers(customer_id),

    order_status VARCHAR(20) NOT NULL,

    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP NOT NULL,

    CONSTRAINT chk_order_status CHECK (
        order_status IN (
            'created',
            'approved',
            'invoiced',
            'processing',
            'shipped',
            'delivered',
            'unavailable',
            'canceled'
        )
    ),

    CONSTRAINT chk_delivery_date CHECK (
        order_delivered_customer_date IS NULL
        OR order_delivered_customer_date
            >= order_purchase_timestamp
    )
);


-- ==========================================
-- 5. Order Items
-- ==========================================

CREATE TABLE IF NOT EXISTS transactional.order_items (
    order_id VARCHAR(64) NOT NULL
        REFERENCES transactional.orders(order_id),

    order_item_id INTEGER NOT NULL,

    product_id VARCHAR(64) NOT NULL
        REFERENCES transactional.products(product_id),

    seller_id VARCHAR(64) NOT NULL
        REFERENCES transactional.sellers(seller_id),

    shipping_limit_date TIMESTAMP,

    price NUMERIC(12, 2) NOT NULL
        CHECK (price >= 0),

    freight_value NUMERIC(12, 2) NOT NULL
        CHECK (freight_value >= 0),

    PRIMARY KEY (order_id, order_item_id)
);


-- ==========================================
-- 6. Order Payments
-- ==========================================

CREATE TABLE IF NOT EXISTS transactional.order_payments (
    order_id VARCHAR(64) NOT NULL
        REFERENCES transactional.orders(order_id),

    payment_sequential INTEGER NOT NULL,

    payment_type VARCHAR(30) NOT NULL,

    payment_installments INTEGER NOT NULL
        CHECK (payment_installments >= 0),

    payment_value NUMERIC(12, 2) NOT NULL
        CHECK (payment_value >= 0),

    PRIMARY KEY (order_id, payment_sequential)
);


-- ==========================================
-- 7. Order Reviews
-- ==========================================

CREATE TABLE IF NOT EXISTS transactional.order_reviews (
    review_id VARCHAR(64) NOT NULL,

    order_id VARCHAR(64) NOT NULL
        REFERENCES transactional.orders(order_id),

    review_score INTEGER NOT NULL
        CHECK (review_score BETWEEN 1 AND 5),

    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP,

    PRIMARY KEY (review_id, order_id)
);

COMMIT;