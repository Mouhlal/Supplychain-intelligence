from pyspark.sql import DataFrame
from pyspark.sql import functions as F


FOREIGN_KEYS = {
    "orders": [
        ("customer_id", "customers", "customer_id")
    ],

    "order_items": [
        ("order_id", "orders", "order_id"),
        ("product_id", "products", "product_id"),
        ("seller_id", "sellers", "seller_id")
    ],

    "order_payments": [
        ("order_id", "orders", "order_id")
    ],

    "order_reviews": [
        ("order_id", "orders", "order_id")
    ]
}


def check_referential_integrity(
    df: DataFrame,
    table_name: str,
    reference_tables: dict[str, DataFrame]
) -> DataFrame:

    relations = FOREIGN_KEYS.get(table_name, [])

    for foreign_key, parent_table, parent_key in relations:

        reference = (
            reference_tables[parent_table]
            .select(
                F.col(parent_key).alias("_reference_key")
            )
            .filter(F.col("_reference_key").isNotNull())
            .distinct()
            .withColumn("_reference_exists", F.lit(True))
        )

        df = df.join(
            reference,
            df[foreign_key] == reference["_reference_key"],
            "left"
        )

        df = df.withColumn(
            "_quality_errors",
            F.when(
                F.col(foreign_key).isNotNull()
                & F.col("_reference_exists").isNull(),

                F.concat(
                    F.col("_quality_errors"),
                    F.array(
                        F.lit(
                            f"ORPHAN_{foreign_key.upper()}"
                        )
                    )
                )

            ).otherwise(F.col("_quality_errors"))
        )

        df = df.drop(
            "_reference_key",
            "_reference_exists"
        )

    return df