
import json

import psycopg

from psycopg import sql

from serving.postgres.config import (
    DB_CONFIG,
    TARGET_SCHEMA,
    TABLES,
    EXPORT_REPORT
)


PRIMARY_KEYS = {

    "dim_date": ["date_key"],

    "dim_customer": ["customer_key"],

    "dim_product": ["product_key"],

    "dim_seller": ["seller_key"],

    "fact_orders": [
        "_source_system",
        "order_id"
    ],

    "fact_order_items": [
        "_source_system",
        "order_id",
        "order_item_id"
    ],

    "delivery_delay_predictions": [
        "order_id"
    ]
}


def validate_primary_key(cursor, table, keys):

    columns = sql.SQL(", ").join(
        sql.Identifier(key)
        for key in keys
    )

    null_conditions = sql.SQL(" OR ").join(
        sql.SQL("{} IS NULL").format(
            sql.Identifier(key)
        )
        for key in keys
    )

    cursor.execute(
        sql.SQL("""
            SELECT COUNT(*)
            FROM {}.{}
            WHERE {}
        """).format(
            sql.Identifier(TARGET_SCHEMA),
            sql.Identifier(table),
            null_conditions
        )
    )

    assert cursor.fetchone()[0] == 0

    cursor.execute(
        sql.SQL("""
            SELECT COUNT(*)
            FROM (
                SELECT {}
                FROM {}.{}
                GROUP BY {}
                HAVING COUNT(*) > 1
            ) duplicates
        """).format(
            columns,
            sql.Identifier(TARGET_SCHEMA),
            sql.Identifier(table),
            columns
        )
    )

    assert cursor.fetchone()[0] == 0


def main():

    with open(
        EXPORT_REPORT,
        encoding="utf-8"
    ) as file:

        report = json.load(file)

    expected = {
        table["table"]: table["source_count"]
        for table in report["tables"]
    }

    assert set(expected) == set(TABLES)

    total_rows = 0

    with psycopg.connect(**DB_CONFIG) as connection:

        with connection.cursor() as cursor:

            for table, expected_count in expected.items():

                cursor.execute(
                    sql.SQL(
                        "SELECT COUNT(*) FROM {}.{}"
                    ).format(
                        sql.Identifier(TARGET_SCHEMA),
                        sql.Identifier(table)
                    )
                )

                actual = cursor.fetchone()[0]

                assert actual == expected_count, table

                if table in PRIMARY_KEYS:

                    validate_primary_key(
                        cursor,
                        table,
                        PRIMARY_KEYS[table]
                    )

                total_rows += actual

                print(
                    f"{table:35} "
                    f"{actual:10} SUCCESS"
                )

            cursor.execute("""
                SELECT
                    _source_system,
                    COUNT(*) AS total_orders,
                    COUNT(is_late) AS analyzable_orders,
                    SUM(is_late) AS late_orders,
                    ROUND(
                        100.0 * SUM(is_late)
                        / NULLIF(COUNT(is_late), 0),
                        2
                    ) AS late_rate

                FROM analytics.fact_orders

                GROUP BY _source_system

                ORDER BY _source_system
            """)

            kpis = cursor.fetchall()

            print("\n========== DELIVERY KPIs ==========")

            for row in kpis:

                print(row)

            cursor.execute("""
                SELECT COUNT(*)
                FROM analytics.delivery_delay_predictions

                WHERE risk_score IS NULL
                   OR risk_score NOT BETWEEN 0 AND 100
                   OR _source_system
                      IS DISTINCT FROM 'olist_historical'
                   OR _is_synthetic
                      IS DISTINCT FROM FALSE
            """)

            invalid_predictions = cursor.fetchone()[0]

            assert invalid_predictions == 0

    print("\n" + "=" * 60)
    print("SERVING VALIDATION REPORT")
    print("=" * 60)

    print(f"Tables validated    : {len(expected)}")
    print(f"Total rows          : {total_rows}")
    print(f"Invalid predictions : {invalid_predictions}")
    print("Primary key checks  : PASSED")
    print("Row reconciliation  : PASSED")

    print("\nSERVING VALIDATION: SUCCESS")


if __name__ == "__main__":
    main()
