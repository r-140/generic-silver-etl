CREATE TABLE customers (
    customer_id VARCHAR(64) PRIMARY KEY,
    full_name   VARCHAR(255) NOT NULL,
    email       VARCHAR(255) NOT NULL,
    updated_at  TIMESTAMP NOT NULL
);

CREATE TABLE orders (
    order_id     VARCHAR(64) PRIMARY KEY,
    customer_id  VARCHAR(64) NOT NULL REFERENCES customers(customer_id),
    total_amount NUMERIC(12, 2) NOT NULL,
    updated_at   TIMESTAMP NOT NULL
);

CREATE TABLE order_items (
    item_id    VARCHAR(64) PRIMARY KEY,
    order_id   VARCHAR(64) NOT NULL REFERENCES orders(order_id),
    sku        VARCHAR(64) NOT NULL,
    qty        INT NOT NULL,
    updated_at TIMESTAMP NOT NULL
);
