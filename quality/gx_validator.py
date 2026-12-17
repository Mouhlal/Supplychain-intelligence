import great_expectations as gx

from pyspark.sql import DataFrame

from quality.rules.expectations import build_expectations
from quality.report_manager import save_quality_report

def validate_dataset(
    df: DataFrame,
    table_name: str
):

    context = gx.get_context(mode="ephemeral")

    source = context.data_sources.add_spark(
        name="supplychain_spark"
    )

    asset = source.add_dataframe_asset(
        name=table_name
    )

    batch = asset.add_batch_definition_whole_dataframe(
        name=f"{table_name}_batch"
    )

    suite = context.suites.add(
        gx.ExpectationSuite(
            name=f"{table_name}_suite"
        )
    )

    for expectation in build_expectations(table_name):

        suite.add_expectation(expectation)

    validation = context.validation_definitions.add(
        gx.ValidationDefinition(
            name=f"{table_name}_validation",
            data=batch,
            suite=suite
        )
    )

    result = validation.run(
        batch_parameters={"dataframe": df}
    )

    print(f"\nQUALITY REPORT: {table_name}")
    print(f"Success: {result.success}")

    for key, value in result.statistics.items():
        print(f"{key}: {value}")

    save_quality_report(result, table_name)
    return result