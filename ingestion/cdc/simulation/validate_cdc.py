from ingestion.cdc.simulation.database import get_connection


TABLES = [
    "customers",
    "products",
    "sellers",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews"
]


def validate_cdc():

    print("=" * 60)
    print("SUPPLYCHAIN - CDC VALIDATION REPORT")
    print("=" * 60)

    with get_connection() as conn:
        with conn.cursor() as cursor:

            print("\n1. TRANSACTIONAL TABLES")

            for table in TABLES:

                cursor.execute(
                    f"SELECT COUNT(*) FROM transactional.{table}"
                )

                count = cursor.fetchone()[0]

                print(f"{table:25} : {count:,}")

                assert count > 0, f"Empty table: {table}"

            print("\n2. ORDER STATUS DISTRIBUTION")

            cursor.execute("""
                SELECT order_status, COUNT(*)
                FROM transactional.orders
                GROUP BY order_status
                ORDER BY order_status
            """)

            for status, count in cursor.fetchall():
                print(f"{status:25} : {count:,}")

            print("\n3. DELIVERY PERFORMANCE")

            cursor.execute("""
                SELECT
                    COUNT(*),
                    COUNT(*) FILTER (
                        WHERE order_delivered_customer_date
                            > order_estimated_delivery_date
                    ),
                    COUNT(*) FILTER (
                        WHERE order_delivered_customer_date
                            <= order_estimated_delivery_date
                    )
                FROM transactional.orders
                WHERE order_status = 'delivered'
            """)

            delivered, late, on_time = cursor.fetchone()

            assert delivered > 0
            assert delivered == late + on_time

            late_rate = late / delivered * 100

            print(f"Delivered orders : {delivered}")
            print(f"Late orders      : {late}")
            print(f"On-time orders   : {on_time}")
            print(f"Late rate        : {late_rate:.2f}%")

            print("\n4. PAYMENT CONSISTENCY")

            cursor.execute("""
                WITH items AS (
                    SELECT
                        order_id,
                        SUM(price + freight_value) AS total
                    FROM transactional.order_items
                    GROUP BY order_id
                ),
                payments AS (
                    SELECT
                        order_id,
                        SUM(payment_value) AS total
                    FROM transactional.order_payments
                    GROUP BY order_id
                )
                SELECT COUNT(*)
                FROM transactional.orders o
                LEFT JOIN items i
                    ON o.order_id = i.order_id
                LEFT JOIN payments p
                    ON o.order_id = p.order_id
                WHERE i.total IS NULL
                   OR p.total IS NULL
                   OR i.total <> p.total
            """)

            invalid_payments = cursor.fetchone()[0]

            print(f"Invalid payments : {invalid_payments}")

            assert invalid_payments == 0

            print("\n5. DELIVERY DATE CONSISTENCY")

            cursor.execute("""
                SELECT COUNT(*)
                FROM transactional.orders
                WHERE order_status = 'delivered'
                AND (
                    order_delivered_customer_date IS NULL
                    OR order_delivered_carrier_date IS NULL
                    OR order_delivered_customer_date
                        < order_delivered_carrier_date
                    OR order_delivered_carrier_date
                        < order_purchase_timestamp
                )
            """)

            invalid_dates = cursor.fetchone()[0]

            print(f"Invalid delivery dates : {invalid_dates}")

            assert invalid_dates == 0

            print("\n6. CDC REPLICATION SLOT")

            cursor.execute("""
                SELECT slot_name, active
                FROM pg_replication_slots
                WHERE slot_name = 'supplychain_slot'
            """)

            slot = cursor.fetchone()

            assert slot is not None
            assert slot[1] is True

            print(f"Replication slot : {slot[0]}")
            print(f"Active           : {slot[1]}")

    print("\n" + "=" * 60)
    print("ALL DATABASE VALIDATION CHECKS PASSED")
    print("=" * 60)


if __name__ == "__main__":
    validate_cdc()