# Data Quality — Supply Chain Decision Intelligence Platform

## 1. Objective

The Data Quality framework ensures that data processed by the Supply Chain platform is reliable, consistent, complete and suitable for analytical and machine learning workloads.

The framework combines Great Expectations, PySpark validation and automated tests.

## 2. Technologies

- Great Expectations 1.25.0: declarative data quality expectations.
- Apache Spark: distributed data validation.
- Delta Lake: reliable storage and schema management.
- Pytest: automated validation tests.
- Airflow: orchestration of validation tasks.

## 3. Data Quality Architecture

Validation is performed throughout the Medallion architecture:

| Layer | Validation |
|---|---|
| Bronze | Raw ingestion and schema validation |
| Silver | Cleaning, casting and business validation |
| Silver Streaming | CDC data quality and transformation validation |
| Silver Unified | Batch and streaming reconciliation |
| Gold Unified | Dimensions, facts and analytical consistency |
| Machine Learning | Feature and prediction validation |

## 4. Quality Dimensions

### Completeness
Checks missing values and mandatory fields.

### Uniqueness
Checks duplicate records and business keys.

### Validity
Checks accepted formats, data types and allowed values.

### Consistency
Checks relationships between datasets and business rules.

### Accuracy
Checks numerical constraints and business calculations.

## 5. Great Expectations

Great Expectations is used to define reusable data quality expectations.

Implementation:
- `quality/rules/expectations.py`
- `quality/test_gx_validation.py`

Validation reports are generated in JSON format under:

`quality/reports/`

## 6. PySpark Validation

Dedicated validation modules are implemented across the processing layers.

Examples:

- `processing/bronze/validate_bronze.py`
- `processing/silver/validate_silver.py`
- `processing/integration/validate_unified_silver.py`
- `processing/integration/validate_unified_gold.py`
- `processing/integration/validate_end_to_end.py`
- `processing/ml/validate_ml.py`

## 7. Machine Learning Data Quality

The ML validation process checks:

- Unique order identifiers.
- Valid binary target labels.
- Non-null timestamps.
- Valid numerical feature ranges.
- Missing feature values.
- Data leakage prevention.

The feature engineering process validates the historical dataset before writing the Delta table.

## 8. Orchestration

Apache Airflow integrates data validation into the processing workflow.

Validation tasks are executed after relevant ingestion and transformation operations.

## 9. Reporting

Validation results are stored as JSON reports.

These reports provide traceability of validation executions and help investigate data quality issues.

## 10. Conclusion

The platform implements a multi-layer Data Quality framework combining Great Expectations, PySpark validations and automated tests.

This approach helps ensure that analytical dashboards and machine learning predictions rely on controlled and validated datasets.