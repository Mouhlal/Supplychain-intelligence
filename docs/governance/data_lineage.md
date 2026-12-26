# Data Lineage — Supply Chain Decision Intelligence Platform

## 1. Objective

Data Lineage documents the origin, movement and transformation of data throughout the Supply Chain Decision Intelligence Platform.

It provides traceability from source systems to analytical outputs and machine learning predictions.

## 2. Data Sources

### Historical source
- Olist E-commerce CSV dataset.
- Nine historical source tables.

### Streaming source
- PostgreSQL operational database.
- Debezium Change Data Capture.
- Apache Kafka event streaming.

## 3. Ingestion Layer

### Batch ingestion
Apache NiFi handles historical data ingestion.

### Streaming ingestion
Debezium captures PostgreSQL changes and publishes CDC events to Kafka.

## 4. Bronze Layer

Historical and streaming data are stored separately:

- `data/lakehouse/bronze/`
- `data/lakehouse/bronze_streaming/cdc_events/`

The Bronze layer preserves the ingested data.

## 5. Silver Layer

The Silver processing layer applies cleaning, normalization, type casting and validation.

Storage locations:

- `data/lakehouse/silver/`
- `data/lakehouse/silver_streaming/`

## 6. Unified Silver

The integration process combines historical and streaming Silver datasets.

Implementation:
`processing/integration/ingest_unified_silver.py`

Output:
`data/lakehouse/silver_unified/`

## 7. Unified Gold

The Gold integration process reads Silver Unified and creates dimensional analytical structures.

Implementation:
`processing/integration/ingest_unified_gold.py`

Outputs:
- 4 dimensions.
- 2 fact tables.

## 8. Data Marts

Implementation:
`processing/integration/ingest_unified_marts.py`

The process uses dimensions and fact tables to generate 8 analytical Data Marts.

## 9. Machine Learning Lineage

The ML pipeline includes:

1. Feature engineering.
2. Model training.
3. Threshold optimization.
4. Prediction generation.
5. MLflow experiment tracking.
6. Model registry.

Main outputs:
- `delivery_delay_features`
- `delivery_delay_predictions`

## 10. Orchestration

Apache Airflow orchestrates the processing workflow through the DAG:

`supplychain_decision_pipeline`

The DAG defines dependencies between Silver, Unified Silver, Unified Gold, Data Marts and machine learning tasks.

## 11. Data Serving and Visualization

The analytical outputs are exposed through the serving layer.

- PostgreSQL Serving: analytical data access.
- Apache Superset: business intelligence and dashboards.
- Grafana: infrastructure monitoring.

## 12. Traceability Metadata

Gold Unified tables include:

- `_source_system`: identifies the source system.
- `_is_synthetic`: identifies synthetic records.
- `_gold_timestamp`: records Gold processing time.

These fields help trace the origin and processing of analytical records.

## 13. Main Implementation References

- `orchestration/dags/supplychain_pipeline.py`
- `processing/integration/ingest_unified_silver.py`
- `processing/integration/ingest_unified_gold.py`
- `processing/integration/ingest_unified_marts.py`
- `processing/gold/ml_features.py`
- `processing/ml/train.py`
- `processing/ml/predict.py`