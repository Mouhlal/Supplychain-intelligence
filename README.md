# SupplyChain — Decision Intelligence Platform

Plateforme décisionnelle Big Data et IA dédiée à l'optimisation de la chaîne logistique e-commerce. Le projet combine ingestion de données, architecture Lakehouse, traitement distribué, modélisation dimensionnelle, Business Intelligence et Machine Learning pour analyser les performances logistiques et anticiper les retards de livraison.

> **Statut :** projet en cours de développement. L'architecture cible inclut des composants dont l'intégration reste à finaliser.

## Sommaire

- [Contexte et objectifs](#contexte-et-objectifs)
- [Architecture](#architecture)
- [Technologies](#technologies)
- [Dataset et analyse exploratoire](#dataset-et-analyse-exploratoire)
- [Architecture Medallion](#architecture-medallion)
- [Modélisation décisionnelle](#modélisation-décisionnelle)
- [Machine Learning](#machine-learning)
- [Démarrage](#démarrage)
- [Roadmap](#roadmap)

## Contexte et objectifs

Les plateformes e-commerce génèrent des données hétérogènes liées aux commandes, clients, vendeurs, paiements et livraisons. Leur exploitation nécessite des pipelines fiables, reproductibles et capables d'évoluer avec la charge.

SupplyChain vise à répondre à deux problématiques :

- **Métier :** identifier les facteurs associés aux retards de livraison, mesurer les performances logistiques et anticiper les commandes à risque.
- **Technique :** concevoir une architecture évolutive combinant l'ingestion batch et streaming, le traitement distribué, la qualité des données et l'orchestration des pipelines.

### Objectifs fonctionnels

- Centraliser les données historiques et les nouveaux événements.
- Nettoyer, valider et enrichir les données.
- Construire des tables de faits et de dimensions.
- Calculer les KPI logistiques et analyser les performances par région, période et vendeur.
- Prédire les risques de retard de livraison.
- Exposer des tableaux de bord métier et superviser les traitements.

## Architecture

Le projet repose sur une architecture hybride Batch & Streaming et un Lakehouse organisé selon le modèle Medallion.

```mermaid
flowchart TD
    A["Olist / CSV historiques"] --> B["Apache NiFi"]
    B --> C["Landing Zone"]
    C --> D["Apache Spark — Batch"]

    E["PostgreSQL — transactions simulées"] --> F["Debezium — CDC"]
    F --> G["Apache Kafka"]
    G --> H["Spark Structured Streaming"]

    D --> I["Bronze — Delta Lake"]
    H --> I
    I --> J["Silver — données nettoyées et validées"]
    J --> K["Gold — données décisionnelles"]
    K --> L["Facts & Dimensions"]
    L --> M["Data Marts & KPI"]
    K --> N["ML Features"]
    M --> O["Apache Superset"]
    N --> P["Spark MLlib"]
    P --> Q["MLflow"]

    R["Apache Airflow"] -. Orchestration .-> D
    R -. Orchestration .-> J
    R -. Orchestration .-> K
    R -. Orchestration .-> P

    S["Great Expectations"] -. Qualité .-> J
    T["Grafana"] -. Supervision .-> R

    classDef bronze fill:#b77943,color:#fff,stroke:#80562f
    classDef silver fill:#64748b,color:#fff,stroke:#475569
    classDef gold fill:#ca9a26,color:#111,stroke:#936d18
    class I bronze
    class J silver
    class K gold
```

*Architecture cible : l'ingestion streaming, le ML, l'orchestration et la restitution sont à compléter ou à valider selon l'avancement du projet.*

## Technologies

| Domaine | Technologies | Rôle |
| --- | --- | --- |
| Analyse exploratoire | Python, Pandas | Compréhension des données et des KPI |
| Ingestion batch | Apache NiFi | Collecte automatisée des fichiers |
| Source transactionnelle | PostgreSQL | Simulation des transactions e-commerce |
| Ingestion streaming | Debezium, Apache Kafka | Capture et diffusion des changements (CDC) |
| Traitement | Apache Spark, PySpark | Nettoyage, jointures, agrégations et traitements distribués |
| Stockage | Delta Lake, Parquet | Tables transactionnelles, versionnement et stockage colonnaire |
| Qualité | Great Expectations, contrôles PySpark | Validation des règles de qualité |
| Analytics | Spark SQL | Analyse multidimensionnelle et calcul des KPI |
| Machine Learning | Spark MLlib, MLflow | Entraînement, évaluation et suivi des modèles |
| Orchestration | Apache Airflow | Planification, dépendances et supervision des tâches |
| Restitution | Apache Superset, Grafana | Dashboards métier et monitoring |
| Infrastructure | Docker, Docker Compose, Git | Environnement reproductible et versionnement |

## Dataset et analyse exploratoire

Le projet utilise le dataset **Brazilian E-Commerce Public Dataset by Olist**, constitué de neuf fichiers CSV contenant des données historiques anonymisées.

| Dataset | Description |
| --- | --- |
| Orders | Commandes, statuts et dates |
| Customers | Clients et localisation |
| Sellers | Vendeurs et localisation |
| Products | Catégories et caractéristiques produits |
| Order Items | Articles, prix et frais de transport |
| Payments | Modes et montants de paiement |
| Reviews | Satisfaction client |
| Geolocation | Localisation géographique |
| Category Translation | Traduction des catégories |

### Résultats de l'EDA

| Indicateur | Résultat |
| --- | ---: |
| Nombre de fichiers CSV | 9 |
| Nombre total de lignes | 1 550 922 |
| Volume initial | 120,35 MiB |
| Total des commandes | 99 441 |
| Livraisons analysables | 96 470 |
| Livraisons en retard | 6 534 |
| Livraisons à temps | 89 936 |
| Taux de retard | 6,77 % |
| Taux de livraison à temps | 93,23 % |
| Délai moyen de livraison | 12,50 jours |
| Retard moyen parmi les livraisons tardives | 10,62 jours |

Les taux sont calculés sur les 96 470 livraisons analysables. L'EDA a également identifié 261 831 doublons exacts dans les données de géolocalisation et 153 259 cellules manquantes dans l'ensemble des fichiers.

Le déséquilibre entre les commandes livrées à temps et celles livrées en retard est un enjeu important pour la future phase Machine Learning.

## Architecture Medallion

| Couche | Contenu | Objectif |
| --- | --- | --- |
| Landing | Fichiers CSV originaux déposés par NiFi | Réception des données |
| Bronze | Tables Delta contenant les données brutes | Conservation, traçabilité et retraitement |
| Silver | Données nettoyées, typées et validées | Qualité et fiabilité |
| Gold | Tables décisionnelles, Data Marts et données ML | Analyse métier et prédiction |

### Ingestion Batch

Le flux Apache NiFi utilise les processeurs suivants :

```text
ListFile → FetchFile → PutFile → Landing Zone
```

Spark lit ensuite les fichiers de Landing et écrit les tables Bronze au format Delta. La séparation entre Landing et Bronze permet de conserver les fichiers originaux et de disposer d'une couche brute structurée et transactionnelle.

### Ingestion Streaming (cible)

Debezium capture les modifications de PostgreSQL via le Change Data Capture (CDC) et publie les événements dans Kafka. Spark Structured Streaming les consomme pour alimenter le Lakehouse.

### Pourquoi Delta Lake ?

- Transactions ACID et cohérence des écritures.
- Format de stockage colonnaire Parquet.
- Gestion du schéma et opérations de mise à jour.
- Historique des versions et Time Travel dans les limites de rétention.
- Support des traitements batch et streaming.

## Modélisation décisionnelle

La couche Gold adopte une modélisation dimensionnelle adaptée aux analyses OLAP.

### Tables de dimensions

| Table | Rôle |
| --- | --- |
| `dim_date` | Axe temporel : jours, mois, années |
| `dim_customer` | Analyse par client et localisation |
| `dim_product` | Analyse par produit et catégorie |
| `dim_seller` | Analyse par vendeur |

### Tables de faits

| Table | Granularité | Rôle |
| --- | --- | --- |
| `fact_orders` | Une ligne par commande | Mesures au niveau des commandes et livraisons |
| `fact_order_items` | Une ligne par article commandé | Analyse détaillée des produits, vendeurs, prix et frais |

Cette séparation des grains vise à éviter les doubles comptabilisations lors du calcul des KPI.

### Data Marts

Les Data Marts sont destinés aux analyses métier : performances de livraison, retards par région et vendeur, tendances temporelles et autres indicateurs logistiques.

### Organisation des données

```text
data/
  lakehouse/
    bronze/
    silver/
    gold/
      dimensions/
        dim_date/
        dim_customer/
        dim_product/
        dim_seller/
      facts/
        fact_orders/
        fact_order_items/
      marts/
      ml/
```

## Machine Learning

La composante prédictive vise à estimer le risque de retard avant la livraison, à partir des informations disponibles au moment de la prédiction.

### Variable cible

`is_late = 1` lorsque la date réelle de livraison est postérieure à la date estimée, et `0` dans le cas contraire, pour les livraisons analysables.

### Approche prévue

- Feature engineering à partir de la couche Gold.
- Séparation temporelle des jeux d'entraînement et de test.
- Prévention de la fuite de données (Data Leakage), notamment des informations postérieures à la prédiction.
- Gestion du déséquilibre des classes.
- Évaluation avec Precision, Recall, F1-score, ROC-AUC et PR-AUC.
- Suivi des expérimentations et versionnement des modèles avec MLflow.

## Démarrage

### Prérequis

- Git
- Python et Java compatibles avec les versions de Spark et Delta Lake utilisées
- Docker et Docker Compose

Depuis la racine du repository, préparer l'environnement Python et installer les dépendances selon la configuration du projet. Configurer les variables d'environnement locales sans publier les identifiants ni les secrets.

### Vérification de l'environnement

```bash
python scripts/check_environment.py
```

### Analyse des sources

Déposer les fichiers Olist dans le répertoire attendu par la configuration du projet, puis exécuter :

```bash
python scripts/data_discovery.py
```

### Services Docker

Pour démarrer les services définis dans le fichier Compose :

```bash
docker compose up -d
docker compose ps
```

L'interface NiFi est accessible, avec le mapping local configuré dans le projet, sur :

```text
https://localhost:8444/nifi
```

Les commandes des pipelines Silver, Gold, streaming et ML seront documentées au fur et à mesure de leur validation.

## Roadmap

- [x] Initialisation du projet et vérification de l'environnement
- [x] Data Discovery et analyse exploratoire
- [x] Ingestion batch avec Apache NiFi
- [x] Stockage Bronze avec Spark et Delta Lake
- [x] Nettoyage et préparation Silver
- [ ] Finalisation et validation de la couche Gold
- [ ] Data Marts, analytics et KPI
- [ ] Ingestion streaming via Debezium et Kafka
- [ ] Modèle de prédiction des retards
- [ ] Orchestration des pipelines avec Airflow
- [ ] Suivi des modèles avec MLflow
- [ ] Dashboards Superset et monitoring Grafana
- [ ] Gouvernance, contrôles d'accès et documentation finale

## Compétences mises en pratique

- Data Engineering et conception de pipelines ETL/ELT.
- Traitement de données distribué et architectures événementielles.
- Data Lakehouse et qualité des données.
- Modélisation dimensionnelle, Star Schema et analytique OLAP.
- Machine Learning appliqué à une problématique métier.
- Conteneurisation, orchestration et bonnes pratiques de versionnement.

## Auteur

**Akram Mouhlal** — Étudiant ingénieur en informatique, spécialisation Data & Intelligence Artificielle à l'EMSI.

Projet réalisé dans une démarche d'apprentissage et de mise en pratique d'une architecture Data Engineering de bout en bout.
