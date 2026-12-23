BEGIN;

-- Configure Replica Identity

ALTER TABLE transactional.customers
    REPLICA IDENTITY FULL;

ALTER TABLE transactional.products
    REPLICA IDENTITY FULL;

ALTER TABLE transactional.sellers
    REPLICA IDENTITY FULL;

ALTER TABLE transactional.orders
    REPLICA IDENTITY FULL;

ALTER TABLE transactional.order_items
    REPLICA IDENTITY FULL;

ALTER TABLE transactional.order_payments
    REPLICA IDENTITY FULL;

ALTER TABLE transactional.order_reviews
    REPLICA IDENTITY FULL;


-- Create CDC Publication

CREATE PUBLICATION supplychain_publication
FOR TABLE
    transactional.customers,
    transactional.products,
    transactional.sellers,
    transactional.orders,
    transactional.order_items,
    transactional.order_payments,
    transactional.order_reviews
WITH (
    publish = 'insert, update, delete'
);

COMMIT;