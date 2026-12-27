# SupplyChain — Decision Intelligence Platform

<p align="center">
  <strong>End-to-End Big Data, Data Engineering &amp; Machine Learning Platform</strong>
</p>

<p align="center">
  <em>From Raw Data to Intelligent Logistics Decisions</em>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.13-blue?logo=python" alt="Python">
  <img src="https://img.shields.io/badge/Apache_Spark-4.0-orange?logo=apachespark" alt="Spark">
  <img src="https://img.shields.io/badge/Delta_Lake-Lakehouse-blue" alt="Delta Lake">
  <img src="https://img.shields.io/badge/Apache_Kafka-4.0-black?logo=apachekafka" alt="Kafka">
  <img src="https://img.shields.io/badge/Apache_Airflow-Orchestration-017CEE?logo=apacheairflow" alt="Airflow">
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker" alt="Docker">
</p>

---

## 1. Présentation du projet

**SupplyChain Decision Intelligence Platform** est une plateforme décisionnelle Big Data conçue pour analyser les performances logistiques du commerce électronique et anticiper les risques de retard de livraison.

Elle centralise les données provenant de différentes sources, les transforme à travers une architecture Lakehouse et exploite des algorithmes de Machine Learning pour produire des informations exploitables par les décideurs.

La plateforme intègre une architecture hybride Batch & Streaming couvrant l'ensemble du cycle de vie des données :

- Ingestion des données historiques et transactionnelles.
- Stockage et transformation avec Delta Lake.
- Contrôle de la qualité et gouvernance des données.
- Modélisation dimensionnelle et analyse décisionnelle.
- Prédiction des retards de livraison.
- Suivi des expérimentations et gestion des modèles.
- Orchestration et supervision des pipelines.
- Visualisation des indicateurs métier et techniques.

## 2. Problématique

Dans le secteur du commerce électronique, la performance logistique représente un facteur déterminant de la satisfaction client.

Les entreprises doivent traiter des volumes importants de données provenant des commandes, clients, vendeurs, produits, paiements et livraisons.

Ces données sont souvent dispersées entre plusieurs systèmes, ce qui rend difficile leur exploitation globale.

**Problématique principale :**

Comment concevoir une plateforme Big Data capable de centraliser, traiter et analyser les données logistiques afin de mesurer les performances de livraison et prédire les risques de retard ?

### Objectifs

1. Centraliser les données historiques et transactionnelles.
2. Garantir la qualité, la cohérence et la traçabilité des données.
3. Construire des indicateurs décisionnels.
4. Identifier les facteurs associés aux retards.
5. Développer un modèle prédictif de risque de retard.
6. Automatiser les traitements et suivre leur exécution.
7. Mettre à disposition des tableaux de bord décisionnels.

## 3. Architecture globale

La plateforme adopte une architecture Medallion composée de trois couches : Bronze, Silver et Gold.

### Architecture technique

```mermaid
flowchart TD
    A[Olist CSV Dataset] --> B[Apache NiFi]
    B --> C[Landing Zone]
    C --> D[Spark Batch]

    E[PostgreSQL Transactional] --> F[Debezium CDC]
    F --> G[Apache Kafka]
    G --> H[Spark Structured Streaming]

    D --> I[Bronze Delta Lake]
    H --> I

    I --> J[Silver Layer]
    J --> K[Gold Layer]

    K --> L[Dimensions and Facts]
    K --> M[Data Marts]
    K --> N[ML Features]

    N --> O[Spark MLlib]
    O --> P[MLflow Tracking]
    P --> Q[Model Registry]

    M --> R[PostgreSQL Serving]
    Q --> S[Risk Predictions]
    S --> R

    R --> T[Apache Superset]

    U[Apache Airflow] -. Orchestration .-> D
    U -. Orchestration .-> J
    U -. Orchestration .-> K
    U -. Orchestration .-> O

    V[Prometheus] --> W[Grafana]
    X[cAdvisor] --> V
    Y[PostgreSQL Exporter] --> V
```

### Flux de données

| Étape | Composant | Responsabilité |
|---|---|---|
| Batch ingestion | Apache NiFi | Collecte des fichiers CSV |
| CDC | Debezium | Capture des changements PostgreSQL |
| Messaging | Apache Kafka | Transport et rétention des événements |
| Processing | Apache Spark | Transformation et analyse |
| Storage | Delta Lake | Stockage des données |
| Analytics | Spark SQL | Construction des indicateurs |
| Machine Learning | Spark MLlib | Prédiction des retards |
| MLOps | MLflow | Tracking et Model Registry |
| Orchestration | Apache Airflow | Automatisation du pipeline |
| Serving | PostgreSQL | Exposition des données analytiques |
| BI | Apache Superset | Visualisation métier |
| Monitoring | Prometheus / Grafana | Supervision technique |

## 4. Technologies utilisées

| Domaine | Technologies |
|---|---|
| Langage | Python |
| Analyse exploratoire | Pandas, NumPy |
| Batch ingestion | Apache NiFi |
| CDC | Debezium |
| Messaging | Apache Kafka |
| Processing | Apache Spark / PySpark |
| Storage | Delta Lake / Parquet |
| Data Quality | Great Expectations, PySpark |
| Analytics | Spark SQL |
| Modélisation | Star Schema, OLAP |
| Machine Learning | Spark MLlib |
| MLOps | MLflow |
| Orchestration | Apache Airflow |
| Database | PostgreSQL |
| Business Intelligence | Apache Superset |
| Monitoring | Prometheus, Grafana, cAdvisor |
| Infrastructure | Docker, Docker Compose |
| Version Control | Git, GitHub |

## 5. Dataset et analyse exploratoire

### Source des données

Le projet utilise le **Brazilian E-Commerce Public Dataset by Olist**, disponible publiquement sur Kaggle.

Dataset : https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

Il contient neuf fichiers CSV couvrant notamment :

- Customers
- Orders
- Order Items
- Order Payments
- Order Reviews
- Products
- Sellers
- Geolocation

### Statistiques du dataset

| Indicateur | Résultat |
|---|---:|
| Nombre de fichiers CSV | 9 |
| Nombre total de lignes | 1 550 922 |
| Volume initial | 120.35 MiB |
| Nombre de commandes | 99 441 |
| Commandes analysables | 96 470 |
| Livraisons en retard | 6 534 |
| Livraisons à temps | 89 936 |
| Taux de retard | 6.77 % |
| Taux de livraison à temps | 93.23 % |
| Délai moyen de livraison | 12.50 jours |
| Retard moyen des livraisons tardives | 10.62 jours |

### Analyse exploratoire

L'analyse exploratoire a été réalisée avec Pandas et NumPy avant les traitements distribués.

Elle a permis de :

- Comprendre la structure des différentes sources.
- Identifier les valeurs manquantes.
- Détecter les doublons.
- Étudier les distributions des variables.
- Analyser les délais de livraison.
- Identifier les régions présentant des taux de retard élevés.

## 6. Architecture Medallion

### Landing Zone

Réception des fichiers CSV historiques à travers Apache NiFi.

### Bronze Layer

Conservation des données brutes dans Delta Lake avec les informations de provenance nécessaires.

### Silver Layer

Nettoyage, normalisation et validation des données :

- Gestion des valeurs manquantes.
- Correction des types.
- Suppression des doublons selon les règles métier.
- Contrôle de cohérence.
- Intégration des données issues du CDC.

### Gold Layer

Construction des données décisionnelles :

- Dimensions.
- Tables de faits.
- Data Marts.
- Cubes analytiques.
- Variables destinées au Machine Learning.

### Pourquoi Delta Lake ?

Delta Lake apporte :

- Transactions ACID.
- Schema Evolution.
- Time Travel.
- Gestion des versions.
- Support des opérations batch et streaming.

## 7. Modélisation décisionnelle

La couche Gold utilise une modélisation dimensionnelle de type **Star Schema**.

### Dimensions

- `dim_date`
- `dim_customer`
- `dim_product`
- `dim_seller`

### Tables de faits

- `fact_orders` : une ligne par commande.
- `fact_order_items` : une ligne par article commandé.

### Data Marts

Huit Data Marts ont été développés :

- `mart_delivery_performance`
- `mart_regional_performance`
- `mart_monthly_performance`
- `mart_seller_performance`
- `mart_category_performance`
- `mart_delivery_cube`
- `mart_time_rollup`
- `mart_custom_aggregations`

Ces structures permettent de réaliser des analyses multidimensionnelles et de faciliter la prise de décision.

## 8. Machine Learning : Prédiction des retards

### Objectif

Prédire si une commande présente un risque de retard de livraison.

La variable cible est définie par :

```python
is_late = (
    order_delivered_customer_date
    > order_estimated_delivery_date
)
```

### Feature Engineering

Les variables utilisées comprennent notamment :

- Date et heure de commande.
- Jour de la semaine.
- Nombre d'articles.
- Nombre de produits distincts.
- Nombre de vendeurs.
- Nombre de catégories.
- Prix total.
- Frais de livraison.
- Poids et volume.
- Région du client.
- Ratio de livraison interrégionale.

### Modèles évalués

Trois algorithmes Spark MLlib ont été comparés :

1. Logistic Regression
2. Gradient Boosted Trees
3. Random Forest

La sélection du modèle repose notamment sur la PR-AUC, adaptée aux problèmes de classification déséquilibrés.

Le modèle sélectionné dans les derniers rapports est **Logistic Regression**.

### Prédictions

Le système produit :

| Champ | Description |
|---|---|
| `prediction` | Classe prédite |
| `late_probability` | Probabilité de retard |
| `risk_score` | Score de risque |
| `risk_level` | Niveau de risque |
| `decision_threshold` | Seuil de décision |
| `model_name` | Modèle utilisé |

Les résultats sont stockés dans Delta Lake et exportés vers PostgreSQL Serving.

## 9. MLOps et orchestration

### MLflow

MLflow est utilisé pour assurer la traçabilité des expérimentations :

- Enregistrement des paramètres.
- Suivi des métriques.
- Sauvegarde des modèles.
- Tracking des expérimentations.
- Gestion des versions.
- Enregistrement du modèle candidat.

Le modèle sélectionné est enregistré sous le nom :

`SupplyChainDeliveryDelay`

Alias :

`candidate`

Les rapports sont disponibles dans `reports/ml/` :

```text
reports/ml/
├── training_report.json
├── threshold_report.json
├── final_evaluation.json
├── mlflow_tracking.json
└── model_registry.json
```

Le tracking et le registry nécessitent un serveur MLflow accessible via `MLFLOW_TRACKING_URI`.

### Apache Airflow

Le DAG principal est :

`supplychain_decision_pipeline`

Il orchestre onze tâches :

1. `bronze_ingestion`
2. `silver_transformation`
3. `unified_silver`
4. `unified_gold`
5. `analytical_data_marts`
6. `ml_feature_engineering`
7. `model_training`
8. `threshold_optimization`
9. `model_prediction`
10. `mlflow_tracking`
11. `model_registry`

Une exécution complète du DAG a été validée avec succès : les onze tâches ont terminé en état `success`.

## 10. Business Intelligence et Monitoring

### PostgreSQL Serving

Une base PostgreSQL dédiée expose les données décisionnelles.

Elle contient quinze tables dans le schéma `analytics` :

- 4 dimensions.
- 2 tables de faits.
- 8 Data Marts.
- 1 table de prédictions.

Cette base constitue la couche de restitution destinée aux outils de visualisation.

### Apache Superset

Superset permet aux utilisateurs métier d'explorer les KPI :

- Nombre de commandes.
- Taux de retard.
- Délai moyen de livraison.
- Performances régionales.
- Performances des vendeurs.
- Analyse des catégories.
- Évolution mensuelle des livraisons.

### Prometheus et Grafana

La supervision technique repose sur :

- Prometheus : collecte et stockage des métriques.
- Grafana : visualisation et alertes.
- cAdvisor : métriques des conteneurs Docker.
- PostgreSQL Exporter : métriques PostgreSQL.

Le monitoring permet de suivre notamment l'utilisation CPU et mémoire des conteneurs.

## 11. Data Governance et Data Quality

La gouvernance des données est documentée dans `docs/governance/`.

Les livrables comprennent :

- Data Catalog.
- Data Dictionary.
- Data Lineage.
- Data Quality.
- Security et RGPD.
- Diagramme de traçabilité.

Le dictionnaire documente seize tables et 226 colonnes.

Les validations sont réparties entre les différentes couches du pipeline afin de contrôler la qualité et la cohérence des données.

Les mesures de sécurité comprennent :

- Gestion des secrets par variables d'environnement.
- Exclusion des fichiers sensibles du dépôt Git.
- Gestion des privilèges PostgreSQL.
- Documentation des aspects liés au RGPD.

## 12. Structure du projet

```text
SupplyChain/
│
├── analytics/
├── data/
│   ├── raw/
│   ├── landing/
│   └── lakehouse/
│
├── docs/
│   └── governance/
│
├── ingestion/
│   ├── batch/
│   ├── cdc/
│   ├── nifi/
│   └── streaming/
│
├── mlops/
│   ├── tracking/
│   └── registry/
│
├── monitoring/
│   ├── grafana/
│   └── prometheus/
│
├── notebooks/
│
├── orchestration/
│   └── dags/
│
├── processing/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── integration/
│   ├── streaming/
│   └── ml/
│
├── quality/
├── reports/
│   ├── governance/
│   ├── ml/
│   └── serving/
│
├── scripts/
├── serving/
│   ├── postgres/
│   └── superset/
│
├── tests/
│
├── docker-compose.yml
├── docker-compose.airflow.yml
├── docker-compose.serving.yml
├── docker-compose.monitoring.yml
├── requirements.txt
├── requirements-lock.txt
└── README.md
```

Les données générées et les fichiers volumineux du Lakehouse ne sont pas versionnés dans Git. Le dépôt contient les scripts et la documentation nécessaires à leur reproduction.

## 13. Installation et démarrage

### Prérequis

- Git.
- Python 3.13.
- Docker Desktop.
- Docker Compose.
- Java compatible avec l'environnement Spark.
- Accès Kaggle pour récupérer le dataset.

### 1. Cloner le dépôt

```bash
git clone https://github.com/Mouhlal/Supplychain-intelligence.git

cd Supplychain-intelligence
```

### 2. Configurer l'environnement

```bash
cp .env.example .env
```

Compléter les variables requises par les différents fichiers Docker Compose.

Ne jamais publier le fichier `.env`.

### 3. Installer les dépendances

```bash
python3 -m venv .venv

source .venv/bin/activate

pip install -r requirements.txt
```

### 4. Télécharger le dataset Olist

Installer Kaggle CLI :

```bash
pip install kaggle
```

Configurer les identifiants Kaggle localement dans `~/.kaggle/kaggle.json`.

Puis exécuter :

```bash
python scripts/download_dataset.py
```

Le script télécharge et extrait les neuf fichiers CSV dans `data/raw/`. Il évite de télécharger à nouveau les données si des fichiers CSV sont déjà présents.

### 5. Démarrer PostgreSQL, Kafka et Debezium

```bash
docker compose up -d postgres kafka

docker compose up -d debezium
```

Vérifier :

```bash
docker compose ps
```

Interfaces :

- Debezium REST API : http://localhost:8083
- Kafka : localhost:9092

### 6. Démarrer Airflow

```bash
docker compose -p supplychain-airflow \
-f docker-compose.airflow.yml up -d
```

Interface :

http://localhost:8080

DAG :

`supplychain_decision_pipeline`

### 7. Démarrer PostgreSQL Serving et Superset

```bash
docker compose -p supplychain-serving \
-f docker-compose.serving.yml up -d
```

Interface Superset :

http://localhost:8088

### 8. Démarrer le monitoring

```bash
docker compose -p supplychain-monitoring \
-f docker-compose.monitoring.yml up -d
```

Interfaces :

- Grafana : http://localhost:3000
- Prometheus : http://localhost:9090

### 9. Vérifier les services

```bash
docker ps
```

Consulter les logs :

```bash
docker compose logs --tail=50
```

**Important :** le démarrage des conteneurs ne configure pas automatiquement toutes les connexions et tous les flux. Le connecteur Debezium, les processeurs NiFi, les connexions Superset et le serveur MLflow doivent être configurés selon leur documentation respective.

## 14. Tests et validation

Le projet contient des scripts de validation et des tests couvrant différentes couches.

Exécuter :

```bash
pytest -v
```

Les validations concernent notamment :

- Ingestion et stockage Bronze.
- Nettoyage et transformations Silver.
- Modélisation dimensionnelle.
- Intégration Gold.
- Traitements CDC et streaming.
- Validation des prédictions ML.

## 15. Limites et perspectives

Les perspectives d'évolution comprennent :

- Renforcer l'intégration et le déploiement continus (CI/CD).
- Déployer un serveur MLflow persistant et centralisé.
- Automatiser davantage le traitement streaming de bout en bout.
- Ajouter des mécanismes avancés de détection d'anomalies.
- Renforcer les mécanismes de sécurité et de gouvernance.
- Optimiser les ressources pour un déploiement à grande échelle.

## 16. Auteur

**Akram Mouhlal**

Étudiant ingénieur en informatique — Spécialisation Data & Intelligence Artificielle.

EMSI — École Marocaine des Sciences de l'Ingénieur.

Projet académique : **SupplyChain Decision Intelligence Platform**

---

<p align="center">
  **SupplyChain — Transforming Logistics Data into Intelligent Decisions**
</p>
