from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)


SOURCE_SCHEMA = StructType([
    StructField("version", StringType(), True),
    StructField("connector", StringType(), True),
    StructField("db", StringType(), True),
    StructField("schema", StringType(), True),
    StructField("table", StringType(), True),
    StructField("snapshot", StringType(), True),
    StructField("ts_ms", LongType(), True),
    StructField("txId", LongType(), True),
    StructField("lsn", LongType(), True)
])


CDC_SCHEMA = StructType([
    StructField("source", SOURCE_SCHEMA, True),
    StructField("op", StringType(), True),
    StructField("ts_ms", LongType(), True),
    StructField("_corrupt_record", StringType(), True)
])