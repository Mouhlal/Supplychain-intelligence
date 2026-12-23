import random
from uuid import uuid4
from datetime import timedelta

from ingestion.cdc.simulation.database import get_connection


def simulate_deliveries(n_orders=50, late_probability=0.20):

    shipped_count = 0
    delivered_count = 0
    late_count = 0
    on_time_count = 0
    reviews_count = 0

    with get_connection() as conn:
        with conn.cursor() as cursor:

            cursor.execute("""
                SELECT
                    order_id,
                    order_purchase_timestamp,
                    order_estimated_delivery_date
                FROM transactional.orders
                WHERE order_status = 'approved'
                ORDER BY order_purchase_timestamp
                LIMIT %s
            """, (n_orders,))

            orders = cursor.fetchall()

            for order_id, purchase_date, estimated_date in orders:

                shipping_date = purchase_date + timedelta(
                    days=random.randint(1, 3)
                )

                cursor.execute("""
                    UPDATE transactional.orders
                    SET
                        order_status = 'shipped',
                        order_delivered_carrier_date = %s
                    WHERE order_id = %s
                """, (shipping_date, order_id))

                shipped_count += 1

                is_late = random.random() < late_probability

                if is_late:
                    delivery_date = estimated_date + timedelta(
                        days=random.randint(1, 10)
                    )
                    review_score = random.randint(1, 3)
                    late_count += 1

                else:
                    delivery_date = max(
                        shipping_date + timedelta(days=1),
                        estimated_date - timedelta(
                            days=random.randint(0, 3)
                        )
                    )
                    review_score = random.randint(3, 5)
                    on_time_count += 1

                cursor.execute("""
                    UPDATE transactional.orders
                    SET
                        order_status = 'delivered',
                        order_delivered_customer_date = %s
                    WHERE order_id = %s
                """, (delivery_date, order_id))

                delivered_count += 1

                review_id = uuid4().hex
                review_date = delivery_date + timedelta(days=1)

                cursor.execute("""
                    INSERT INTO transactional.order_reviews (
                        review_id,
                        order_id,
                        review_score,
                        review_creation_date,
                        review_answer_timestamp
                    )
                    VALUES (%s, %s, %s, %s, %s)
                """, (
                    review_id,
                    order_id,
                    review_score,
                    review_date,
                    review_date + timedelta(hours=2)
                ))

                reviews_count += 1

        conn.commit()

    late_rate = (
        late_count / delivered_count * 100
        if delivered_count else 0
    )

    print("=" * 50)
    print("DELIVERY SIMULATION REPORT")
    print("=" * 50)
    print(f"Orders shipped   : {shipped_count}")
    print(f"Orders delivered : {delivered_count}")
    print(f"On-time orders   : {on_time_count}")
    print(f"Late orders      : {late_count}")
    print(f"Late rate        : {late_rate:.2f}%")
    print(f"Reviews created  : {reviews_count}")
    print("Status           : SUCCESS")


if __name__ == "__main__":
    simulate_deliveries()