from delta.tables import DeltaTable
from pyspark.sql import functions as F

from ingestion.cdc.simulation.database import (
    get_connection
)

from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.silver.config import (
    SILVER_STREAMING_DIR,
    TABLE_PROCESSING_ORDER,
    PRIMARY_KEYS
)


def validate_silver_streaming():

    spark = create_streaming_spark_session(
        "SupplyChainSilverValidation"
    )

    connection = None

    try:

        connection = get_connection()

        tables = {}

        total_postgres = 0
        total_silver = 0
        total_deleted = 0

        print("=" * 60)
        print("POSTGRESQL VS SILVER STREAMING")
        print("=" * 60)

        with connection.cursor() as cursor:

            cursor.execute(
                "SET TRANSACTION ISOLATION LEVEL "
                "REPEATABLE READ, READ ONLY"
            )

            for table_name in TABLE_PROCESSING_ORDER:

                path = str(
                    SILVER_STREAMING_DIR / table_name
                )

                assert DeltaTable.isDeltaTable(
                    spark, path
                ), f"{table_name}: Missing Delta table"

                df = (
                    spark.read
                    .format("delta")
                    .load(path)
                )

                active_df = df.filter(
                    F.col("_is_deleted") == False
                )

                deleted_count = df.filter(
                    F.col("_is_deleted") == True
                ).count()

                silver_count = active_df.count()

                keys = PRIMARY_KEYS[table_name]

                duplicate_count = (
                    df.count()
                    - df.select(*keys).distinct().count()
                )

                cursor.execute(
                    f"SELECT COUNT(*) "
                    f"FROM transactional.{table_name}"
                )

                postgres_count = cursor.fetchone()[0]

                # Comparaison des clés métier
                cursor.execute(
                    f"SELECT {', '.join(keys)} "
                    f"FROM transactional.{table_name}"
                )

                postgres_keys = set(
                    cursor.fetchall()
                )

                silver_keys = {
                    tuple(row)
                    for row in active_df.select(
                        *keys
                    ).collect()
                }

                missing_keys = (
                    postgres_keys - silver_keys
                )

                extra_keys = (
                    silver_keys - postgres_keys
                )

                print("\n" + "-" * 50)
                print(f"TABLE: {table_name}")
                print("-" * 50)

                print(f"PostgreSQL : {postgres_count}")
                print(f"Silver     : {silver_count}")
                print(f"Deleted    : {deleted_count}")
                print(f"Duplicates : {duplicate_count}")
                print(f"Missing keys: {len(missing_keys)}")
                print(f"Extra keys  : {len(extra_keys)}")

                assert postgres_count == silver_count
                assert duplicate_count == 0
                assert not missing_keys
                assert not extra_keys

                print("Status     : SUCCESS")

                tables[table_name] = active_df

                total_postgres += postgres_count
                total_silver += silver_count
                total_deleted += deleted_count

            # Comparaison des statuts de commandes

            cursor.execute("""
                SELECT order_status, COUNT(*)
                FROM transactional.orders
                GROUP BY order_status
            """)

            postgres_statuses = dict(
                cursor.fetchall()
            )

            silver_statuses = {
                row["order_status"]: row["count"]
                for row in (
                    tables["orders"]
                    .groupBy("order_status")
                    .count()
                    .collect()
                )
            }

            assert postgres_statuses == silver_statuses

            print("\nORDER STATUS COMPARISON")
            print(f"PostgreSQL: {postgres_statuses}")
            print(f"Silver    : {silver_statuses}")

            # Comparaison du statut de chaque commande

            cursor.execute("""
                SELECT order_id, order_status
                FROM transactional.orders
            """)

            postgres_orders = dict(
                cursor.fetchall()
            )

            silver_orders = {
                row["order_id"]: row["order_status"]
                for row in tables["orders"].select(
                    "order_id",
                    "order_status"
                ).collect()
            }

            assert postgres_orders == silver_orders

        # Validation des clés étrangères

        foreign_keys = [
            ("orders", "customers", "customer_id"),
            ("order_items", "orders", "order_id"),
            ("order_items", "products", "product_id"),
            ("order_items", "sellers", "seller_id"),
            ("order_payments", "orders", "order_id"),
            ("order_reviews", "orders", "order_id")
        ]

        print("\n" + "=" * 60)
        print("REFERENTIAL INTEGRITY")
        print("=" * 60)

        total_orphans = 0

        for child, parent, key in foreign_keys:

            orphans = (
                tables[child]
                .join(
                    tables[parent]
                    .select(key)
                    .distinct(),
                    on=key,
                    how="left_anti"
                )
                .count()
            )

            print(
                f"{child} -> {parent}: "
                f"{orphans} orphans"
            )

            total_orphans += orphans

        assert total_orphans == 0

        print("\n" + "=" * 60)
        print("DELIVERY PERFORMANCE")
        print("=" * 60)

        orders = tables["orders"]

        orders.groupBy(
            "order_status"
        ).count().show()

        orders.filter(
            F.col("order_status") == "delivered"
        ).agg(
            F.count("*").alias("delivered_orders"),

            F.sum("is_late").alias("late_orders"),

            F.sum(
                F.when(
                    F.col("is_late") == 0, 1
                ).otherwise(0)
            ).alias("on_time_orders"),

            F.round(
                F.avg("is_late") * 100, 2
            ).alias("late_rate_pct"),

            F.round(
                F.avg("delivery_days"), 2
            ).alias("avg_delivery_days")

        ).show()

        print("\n" + "=" * 60)
        print("FINAL SILVER VALIDATION REPORT")
        print("=" * 60)

        print(f"PostgreSQL records: {total_postgres}")
        print(f"Silver records    : {total_silver}")
        print(f"Deleted records   : {total_deleted}")
        print(f"Orphan records    : {total_orphans}")
        print(f"Tables validated  : {len(tables)}")

        assert total_postgres == total_silver

        print("\nSILVER STREAMING VALIDATION: SUCCESS")

    finally:

        if connection is not None:
            connection.close()

        spark.stop()


if __name__ == "__main__":

    validate_silver_streaming()