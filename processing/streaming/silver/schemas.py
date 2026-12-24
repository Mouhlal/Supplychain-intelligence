from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

from processing.silver.schemas import TABLE_SCHEMAS

from processing.streaming.silver.config import (
    TABLE_PROCESSING_ORDER
)


def build_cdc_schema(table_name: str) -> StructType:

    business_schema = TABLE_SCHEMAS[table_name]

    return StructType([
        StructField(
            column_name,
            StringType(),
            True
        )
        for column_name in business_schema
    ])


CDC_TABLE_SCHEMAS = {
    table_name: build_cdc_schema(table_name)
    for table_name in TABLE_PROCESSING_ORDER
}