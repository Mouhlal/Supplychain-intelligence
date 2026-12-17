import great_expectations as gx

from processing.spark_session import create_spark_session


def main():

    spark = create_spark_session("SupplyChain-GX-Test")

    try:

        # 1. Create sample data
        df = spark.createDataFrame(
            [
                (1, "delivered", 250.0),
                (2, "shipped", 400.0),
                (3, "processing", 150.0)
            ],
            ["order_id", "status", "amount"]
        )

        # 2. Initialize GX Context
        context = gx.get_context(mode="ephemeral")

        # 3. Configure Spark Data Source
        data_source = context.data_sources.add_spark(
            name="supplychain_spark"
        )

        # 4. Create Data Asset
        data_asset = data_source.add_dataframe_asset(
            name="orders_test"
        )

        # 5. Create Batch Definition
        batch_definition = (
            data_asset.add_batch_definition_whole_dataframe(
                name="orders_batch"
            )
        )

        # 6. Create Expectation Suite
        suite = context.suites.add(
            gx.ExpectationSuite(name="orders_test_suite")
        )

        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="order_id"
            )
        )

        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeUnique(
                column="order_id"
            )
        )

        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="amount",
                min_value=0
            )
        )

        # 7. Create Validation Definition
        validation = context.validation_definitions.add(
            gx.ValidationDefinition(
                name="orders_validation",
                data=batch_definition,
                suite=suite
            )
        )

        # 8. Execute validation
        result = validation.run(
            batch_parameters={"dataframe": df}
        )

        print("\nValidation success:", result.success)
        print("Statistics:", result.statistics)

        assert result.success

        print("Spark and Great Expectations: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()