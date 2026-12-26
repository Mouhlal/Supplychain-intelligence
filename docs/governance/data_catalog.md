# Data Catalog — Supply Chain Decision Intelligence Platform

## 1. Présentation

Le Data Catalog centralise l'inventaire des données utilisées dans la plateforme Supply Chain Decision Intelligence.

Il permet d'identifier les sources, les couches de stockage, les transformations et les usages métier.

## 2. Architecture Medallion

| Layer | Description | Storage |
|---|---|---|
| Bronze | Données brutes historiques | Delta Lake |
| Bronze Streaming | Événements CDC | Delta Lake |
| Silver | Données nettoyées et normalisées | Delta Lake |
| Silver Streaming | Données CDC transformées | Delta Lake |
| Silver Unified | Données batch et streaming intégrées | Delta Lake |
| Gold | Données analytiques | Delta Lake |

## 3. Bronze Layer

Tables historiques :
- customers
- geolocation
- order_items
- order_payments
- order_reviews
- orders
- product_category_name_translation
- products
- sellers

Source : Olist E-commerce Dataset.

Bronze Streaming :
- cdc_events

Source : PostgreSQL CDC via Debezium et Kafka.

## 4. Silver Layer

Tables nettoyées :
- customers
- geolocation
- order_items
- order_payments
- order_reviews
- orders
- product_category_name_translation
- products
- sellers

Les transformations incluent le nettoyage, le casting des types, la normalisation et la validation de la qualité.

## 5. Gold Unified Layer

### Dimensions
- dim_date
- dim_customer
- dim_product
- dim_seller

### Facts
- fact_orders
- fact_order_items

### Data Marts
- mart_delivery_performance
- mart_regional_performance
- mart_monthly_performance
- mart_seller_performance
- mart_category_performance
- mart_delivery_cube
- mart_time_rollup
- mart_custom_aggregations

### Machine Learning
- delivery_delay_features
- delivery_delay_predictions

## 6. Utilisation métier

Les données Gold alimentent :
- Les dashboards Apache Superset.
- Le monitoring Grafana.
- Les analyses décisionnelles.
- Les modèles de prédiction des retards de livraison.

## 7. Technologies

- Apache NiFi
- Apache Kafka
- Debezium
- Apache Spark
- Delta Lake
- PostgreSQL
- Apache Airflow
- MLflow
- Apache Superset
- Prometheus et Grafana