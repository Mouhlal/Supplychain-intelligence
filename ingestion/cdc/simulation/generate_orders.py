import random
from uuid import uuid4
from datetime import datetime, timedelta
from decimal import Decimal

from ingestion.cdc.simulation.database import get_connection


def generate_orders(n_orders=100):

    total_items = 0
    total_payments = 0

    with get_connection() as conn:
        with conn.cursor() as cursor:

            cursor.execute(
                "SELECT customer_id FROM transactional.customers"
            )
            customers = [row[0] for row in cursor.fetchall()]

            cursor.execute(
                "SELECT product_id FROM transactional.products"
            )
            products = [row[0] for row in cursor.fetchall()]

            cursor.execute(
                "SELECT seller_id FROM transactional.sellers"
            )
            sellers = [row[0] for row in cursor.fetchall()]

            if not customers or not products or not sellers:
                raise ValueError("Reference data is missing")

            for _ in range(n_orders):

                order_id = uuid4().hex
                customer_id = random.choice(customers)

                purchase_date = datetime.now()
                approved_date = purchase_date

                estimated_date = purchase_date + timedelta(
                    days=random.randint(5, 20)
                )

                cursor.execute("""
                    INSERT INTO transactional.orders (
                        order_id,
                        customer_id,
                        order_status,
                        order_purchase_timestamp,
                        order_approved_at,
                        order_estimated_delivery_date
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (
                    order_id,
                    customer_id,
                    "approved",
                    purchase_date,
                    approved_date,
                    estimated_date
                ))

                order_total = Decimal("0.00")
                n_items = random.randint(1, 4)

                for item_id in range(1, n_items + 1):

                    product_id = random.choice(products)
                    seller_id = random.choice(sellers)

                    price = Decimal(
                        random.randint(2000, 50000)
                    ) / 100

                    freight = Decimal(
                        random.randint(500, 5000)
                    ) / 100

                    shipping_limit = purchase_date + timedelta(days=3)

                    cursor.execute("""
                        INSERT INTO transactional.order_items (
                            order_id,
                            order_item_id,
                            product_id,
                            seller_id,
                            shipping_limit_date,
                            price,
                            freight_value
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """, (
                        order_id,
                        item_id,
                        product_id,
                        seller_id,
                        shipping_limit,
                        price,
                        freight
                    ))

                    order_total += price + freight
                    total_items += 1

                payment_type = random.choice([
                    "credit_card",
                    "debit_card",
                    "boleto",
                    "voucher"
                ])

                installments = (
                    random.randint(1, 6)
                    if payment_type == "credit_card"
                    else 1
                )

                cursor.execute("""
                    INSERT INTO transactional.order_payments (
                        order_id,
                        payment_sequential,
                        payment_type,
                        payment_installments,
                        payment_value
                    )
                    VALUES (%s, %s, %s, %s, %s)
                """, (
                    order_id,
                    1,
                    payment_type,
                    installments,
                    order_total
                ))

                total_payments += 1

        conn.commit()

    print("=" * 50)
    print("ORDER GENERATION REPORT")
    print("=" * 50)
    print(f"Orders generated   : {n_orders}")
    print(f"Items generated    : {total_items}")
    print(f"Payments generated : {total_payments}")
    print("Status             : SUCCESS")


if __name__ == "__main__":
    generate_orders()