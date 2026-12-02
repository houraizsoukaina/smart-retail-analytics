"""
================================================================
SMART RETAIL ANALYTICS — Airflow DAG
================================================================
RÔLE DE CE FICHIER :
    Orchestrer l'ensemble du pipeline Big Data.
    Apache Airflow lit ce fichier pour comprendre quelles tâches
    exécuter, dans quel ordre, et à quelle fréquence.

LE DAG (Directed Acyclic Graph) :
    C'est un graphe orienté sans boucle. Chaque nœud est une tâche.
    
    Notre workflow :
    1. Génération Dataset
       ↓
    2. Envoi vers Kafka (Producer)
       ↓
    3. Traitement Batch (Bronze → Silver)
       ↓
    4. Analytics SQL (Silver → Gold)
       ↓
    5. Machine Learning (Silver → Gold ML)

NOTE SUR LE STREAMING :
    Le traitement Streaming (Kafka → Bronze) tourne idéalement
    en continu (24/7) et n'est généralement pas orchestré par 
    un DAG Batch. Dans notre architecture de démonstration, 
    on suppose qu'il tourne en arrière-plan.

EXÉCUTION :
    Ce DAG est lu automatiquement par Airflow au démarrage.
    Interface web : http://localhost:8083 (admin / admin)
================================================================
"""

from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.dates import days_ago

# ---------------------------------------------------------------
# PARAMÈTRES PAR DÉFAUT DU DAG
# ---------------------------------------------------------------
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email': ['admin@smartretail.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# ---------------------------------------------------------------
# DÉFINITION DU DAG
# ---------------------------------------------------------------
dag = DAG(
    'smart_retail_pipeline',
    default_args=default_args,
    description='Pipeline complet Big Data (Dataset → Kafka → Spark → MinIO)',
    schedule_interval='@daily', # Exécution tous les jours à minuit
    catchup=False,              # Ne pas rattraper les exécutions passées
    tags=['smart_retail', 'spark', 'kafka', 'ml'],
)


# ================================================================
# TÂCHES (TASKS)
# ================================================================

# 1. Message de démarrage
# ---------------------------------------------------------------
start_pipeline = BashOperator(
    task_id='start_pipeline',
    bash_command='echo "🚀 Démarrage du pipeline Smart Retail Analytics..."',
    dag=dag,
)

# 2. Génération du Dataset
# ---------------------------------------------------------------
# On utilise BashOperator pour appeler le script Python
generate_dataset = BashOperator(
    task_id='generate_dataset',
    bash_command='python /app/scripts/generate_dataset.py',
    dag=dag,
)

# 3. Producer Kafka
# ---------------------------------------------------------------
# Envoie les données vers Kafka en mode rapide (pour la démo quotidienne)
kafka_producer = BashOperator(
    task_id='kafka_producer_fast',
    bash_command='python /app/kafka/producer.py --fast',
    dag=dag,
)

# 4. Spark Batch (Bronze -> Silver)
# ---------------------------------------------------------------
# Nettoyage des données de la veille
spark_batch = SparkSubmitOperator(
    task_id='spark_batch_processing',
    application='/app/spark/batch_processing.py',
    conn_id='spark_default', # Connexion configurée dans Airflow
    name='Airflow-Batch-Processing',
    # Optionnel: on utilise local mode ici si on veut tester le pipeline complet 
    # sans dépendre du streaming pour la démo
    application_args=['--local'], 
    dag=dag,
)

# 5. Spark SQL Analytics (Silver -> Gold)
# ---------------------------------------------------------------
# Calcul des KPIs
spark_analytics = SparkSubmitOperator(
    task_id='spark_sql_analytics',
    application='/app/spark/analytics.py',
    conn_id='spark_default',
    name='Airflow-SQL-Analytics',
    application_args=['--local'],
    dag=dag,
)

# 6. Spark Machine Learning
# ---------------------------------------------------------------
# Prédiction des ventes
spark_ml = SparkSubmitOperator(
    task_id='spark_machine_learning',
    application='/app/spark/ml_model.py',
    conn_id='spark_default',
    name='Airflow-ML',
    application_args=['--local', '--algo', 'rf'],
    dag=dag,
)

# 7. Message de fin
# ---------------------------------------------------------------
end_pipeline = BashOperator(
    task_id='end_pipeline',
    bash_command='echo "✅ Pipeline terminé avec succès ! Les données Gold sont prêtes pour Power BI."',
    dag=dag,
)


# ================================================================
# ORDRE D'EXÉCUTION (DÉPENDANCES)
# ================================================================
# L'opérateur ">>" définit que la tâche de droite dépend de la tâche de gauche.

start_pipeline >> generate_dataset >> kafka_producer >> spark_batch
spark_batch >> [spark_analytics, spark_ml] >> end_pipeline

# ---------------------------------------------------------------
# EXPLICATION DU FLUX :
#
# 1. start_pipeline
#    ↓
# 2. generate_dataset
#    ↓
# 3. kafka_producer
#    ↓
# 4. spark_batch
#    ↙          ↘ (Exécution en parallèle)
# 5. analytics    6. ml_model
#    ↘          ↙
# 7. end_pipeline
# ---------------------------------------------------------------
