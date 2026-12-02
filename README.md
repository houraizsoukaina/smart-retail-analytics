# Smart Retail Analytics

Plateforme Big Data d'analyse des ventes e-commerce, de l'ingestion en temps réel jusqu'au tableau de bord décisionnel.

Projet du module Big Data — filière Big Data & Intelligence Artificielle, École Polytechnique d'Agadir (2025/2026).
Réalisé par **Soukaina HOURAIZ** et **Imane Boujbara**, encadré par le Pr. Yassine Oukdach.

## Objectif

Collecter des commandes e-commerce, les traiter en temps réel, les stocker dans un Data Lake, puis les analyser pour répondre à des questions métier : chiffre d'affaires, produits les plus vendus, villes les plus actives, moyens de paiement, évolution des ventes, prédiction du montant des ventes.

## Architecture

```
CSV de commandes ──► Kafka (topic ecommerce_orders) ──► Spark Structured Streaming
                                                              │
                                                              ▼
                                         MinIO (Data Lake, architecture Medallion)
                                           Bronze : données brutes
                                           Silver : données nettoyées et typées
                                           Gold   : agrégats + prédictions ML
                                                              │
                                                              ▼
                                                  Power BI (tableau de bord)

            Apache Airflow orchestre l'ensemble du pipeline (DAG ecommerce_pipeline)
```

## Technologies

| Rôle | Outil |
|---|---|
| Ingestion temps réel | Apache Kafka (producteur Python) |
| Traitement | Apache Spark : Structured Streaming, Spark SQL, traitement batch |
| Machine Learning | Spark MLlib : RandomForestRegressor, LinearRegression (RMSE, MAE, R²) |
| Stockage | MinIO (compatible S3), couches Bronze / Silver / Gold |
| Orchestration | Apache Airflow |
| Visualisation | Power BI (mesures DAX fournies) |
| Déploiement | Docker Compose |

## Structure du dépôt

```
airflow/dags/        DAG Airflow du pipeline complet
kafka/               producteur Kafka, création des topics, test de connexion
spark/               streaming, batch (Silver/Gold), analyses Spark SQL, modèle MLlib
scripts/             génération du jeu de données, démarrage et arrêt de la plateforme
powerbi/             guide du tableau de bord et mesures DAX
docker-compose.yml   Kafka, Zookeeper, Spark, MinIO, Airflow, PostgreSQL
```

## Lancer le projet

Prérequis : Docker Desktop et Python 3.

```powershell
# 1. Configuration
copy .env.example .env          # puis renseigner les valeurs <a-definir>

# 2. Jeu de données synthétique (inspiré du dataset Olist Brazilian E-Commerce)
pip install pandas numpy faker
python scripts\generate_dataset.py   # écrit data\raw\ecommerce_data.csv

# 3. Démarrage de la plateforme
.\scripts\start.ps1                  # ou : docker-compose up -d --build
```

Interfaces locales : Kafka UI (http://localhost:8080), Spark Master (http://localhost:8081), Airflow (http://localhost:8083), console MinIO (http://localhost:9001).
Les identifiants présents dans `docker-compose.yml` sont des valeurs par défaut pour un usage local uniquement.

## Indicateurs produits (couche Gold)

Chiffre d'affaires total, nombre de commandes et de clients, panier moyen, ventes par catégorie, par ville et par moyen de paiement, top produits et top clients, évolution journalière et mensuelle, prédictions du modèle de Machine Learning.

## Données

Le jeu de données est **synthétique** : il est généré par `scripts/generate_dataset.py` (bibliothèque Faker, graine fixe) et n'est pas versionné dans ce dépôt.
