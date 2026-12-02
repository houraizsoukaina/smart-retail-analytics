"""
================================================================
SMART RETAIL ANALYTICS — Spark SQL Analytics (Silver → Gold)
================================================================
RÔLE DE CE FICHIER :
    Traite les données propres (Silver) pour créer la couche
    analytique (Gold). Calcule les agrégations métiers (KPIs)
    utilisées par le dashboard Power BI.

    Utilise l'API Spark SQL pour des requêtes claires et performantes.

TABLES GOLD CRÉÉES :
    1. gold_kpis_global       : Chiffre d'affaires, total commandes...
    2. gold_sales_by_date     : Évolution temporelle (jour/mois/année)
    3. gold_sales_by_category : Performances par catégorie de produits
    4. gold_sales_by_city     : Performances géographiques
    5. gold_top_customers     : Segmentation et top clients
    6. gold_payment_stats     : Répartition des paiements
    7. gold_delivery_stats    : Analyse des délais de livraison

EXÉCUTION :
    docker exec spark-master spark-submit /app/spark/analytics.py

    # Ou en local (sans MinIO) :
    spark-submit spark/analytics.py --local
================================================================
"""

import os
import sys
import argparse
from datetime import datetime
from loguru import logger

from pyspark.sql import SparkSession, DataFrame

# Imports depuis le projet
sys.path.insert(0, os.path.dirname(__file__))
from spark_utils import (
    create_spark_session,
    ensure_buckets,
    SILVER_PATH, GOLD_PATH
)

# ---------------------------------------------------------------
# LOGGER
# ---------------------------------------------------------------
logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>ANALYTICS</cyan> | {message}",
    colorize=True,
    level="INFO"
)


# ================================================================
# LECTURE DES DONNÉES SILVER
# ================================================================

def load_silver_data(spark: SparkSession, local_mode: bool = False) -> DataFrame:
    """Charge les données Silver et les expose comme une table SQL."""
    
    if local_mode:
        # En mode local, on peut lire un dump CSV ou Parquet local s'il existe
        # Pour cet exemple, on suppose qu'un fichier Parquet local pourrait exister
        local_path = "/app/data/silver/orders_cleaned.parquet"
        if os.path.exists(local_path):
             df = spark.read.parquet(local_path)
             logger.info(f"Lecture locale depuis {local_path}")
        else:
             logger.error("Fichier Silver local non trouvé. Exécutez le mode normal ou fournissez les données.")
             raise FileNotFoundError(local_path)
    else:
        logger.info(f"📡 Lecture MinIO Silver : {SILVER_PATH}")
        df = spark.read.format("parquet").load(SILVER_PATH)

    # Création de la vue temporaire pour utiliser Spark SQL
    df.createOrReplaceTempView("silver_orders")
    logger.success(f"✅ Table 'silver_orders' créée ({df.count():,} lignes)")
    
    return df


# ================================================================
# REQUÊTES SQL (KPIs)
# ================================================================

def compute_global_kpis(spark: SparkSession) -> DataFrame:
    """Calcule les KPIs globaux (CA total, commandes, clients, etc.)."""
    logger.info("📊 Calcul des KPIs globaux...")
    
    query = """
    SELECT 
        COUNT(DISTINCT order_id) AS total_orders,
        COUNT(DISTINCT customer_id) AS total_customers,
        COUNT(DISTINCT product_category) AS total_categories,
        ROUND(SUM(total_with_freight), 2) AS total_revenue,
        ROUND(SUM(total_amount), 2) AS total_sales_revenue,
        ROUND(SUM(freight_value), 2) AS total_freight_cost,
        ROUND(AVG(total_with_freight), 2) AS average_basket_value,
        ROUND(AVG(review_score), 2) AS average_review_score,
        ROUND(AVG(delivery_time), 1) AS average_delivery_days,
        SUM(is_fast_delivery) AS fast_delivery_count,
        SUM(is_satisfied) AS satisfied_customers_count
    FROM silver_orders
    """
    df = spark.sql(query)
    df.show()
    return df


def compute_sales_by_date(spark: SparkSession) -> DataFrame:
    """Calcule l'évolution des ventes dans le temps (par mois/année)."""
    logger.info("📅 Calcul des ventes par période...")
    
    query = """
    SELECT 
        order_year,
        order_month,
        order_year_month,
        COUNT(DISTINCT order_id) AS monthly_orders,
        ROUND(SUM(total_with_freight), 2) AS monthly_revenue,
        ROUND(AVG(total_with_freight), 2) AS monthly_avg_basket,
        ROUND(AVG(review_score), 2) AS monthly_avg_review
    FROM silver_orders
    GROUP BY order_year, order_month, order_year_month
    ORDER BY order_year, order_month
    """
    df = spark.sql(query)
    return df


def compute_sales_by_category(spark: SparkSession) -> DataFrame:
    """Calcule les performances par catégorie de produit."""
    logger.info("🏷️  Calcul des ventes par catégorie...")
    
    query = """
    SELECT 
        product_category_display AS category,
        COUNT(DISTINCT order_id) AS order_count,
        SUM(quantity) AS items_sold,
        ROUND(SUM(total_with_freight), 2) AS total_revenue,
        ROUND(AVG(price), 2) AS average_price,
        ROUND(AVG(review_score), 2) AS average_review
    FROM silver_orders
    WHERE product_category_display IS NOT NULL
    GROUP BY product_category_display
    ORDER BY total_revenue DESC
    """
    df = spark.sql(query)
    return df


def compute_sales_by_city(spark: SparkSession) -> DataFrame:
    """Calcule les performances géographiques."""
    logger.info("📍 Calcul des ventes par ville...")
    
    query = """
    SELECT 
        customer_state AS state,
        customer_city AS city,
        COUNT(DISTINCT customer_id) AS unique_customers,
        COUNT(DISTINCT order_id) AS order_count,
        ROUND(SUM(total_with_freight), 2) AS total_revenue,
        ROUND(AVG(freight_value), 2) AS avg_freight,
        ROUND(AVG(delivery_time), 1) AS avg_delivery_time
    FROM silver_orders
    GROUP BY customer_state, customer_city
    ORDER BY total_revenue DESC
    """
    df = spark.sql(query)
    return df


def compute_top_customers(spark: SparkSession) -> DataFrame:
    """Analyse les meilleurs clients (RFM simplifié)."""
    logger.info("👥 Calcul de l'analyse clients...")
    
    query = """
    SELECT 
        customer_id,
        customer_city,
        COUNT(DISTINCT order_id) AS total_orders,
        SUM(quantity) AS total_items,
        ROUND(SUM(total_with_freight), 2) AS lifetime_value,
        ROUND(AVG(review_score), 2) AS avg_review_given,
        MAX(order_date) AS last_order_date
    FROM silver_orders
    GROUP BY customer_id, customer_city
    ORDER BY lifetime_value DESC
    LIMIT 1000
    """
    df = spark.sql(query)
    return df


def compute_payment_stats(spark: SparkSession) -> DataFrame:
    """Analyse la répartition des modes de paiement."""
    logger.info("💳 Calcul des statistiques de paiement...")
    
    query = """
    SELECT 
        payment_type,
        COUNT(DISTINCT order_id) AS order_count,
        ROUND(SUM(payment_value), 2) AS total_payment_volume,
        ROUND(AVG(payment_value), 2) AS avg_payment_value,
        ROUND(AVG(payment_installments), 1) AS avg_installments
    FROM silver_orders
    GROUP BY payment_type
    ORDER BY total_payment_volume DESC
    """
    df = spark.sql(query)
    return df


# ================================================================
# SAUVEGARDE EN GOLD
# ================================================================

def save_gold_table(df: DataFrame, table_name: str, local_mode: bool = False):
    """Sauvegarde un DataFrame dans la couche Gold."""
    
    if local_mode:
        path = f"/app/data/gold/{table_name}"
    else:
        path = f"{GOLD_PATH}{table_name}/"
        
    logger.info(f"   💾 Sauvegarde {table_name} → {path}")
    
    # Écriture en Parquet (overwrite pour remplacer les anciennes analyses)
    df.coalesce(1).write \
        .format("parquet") \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .save(path)
    
    # Sauvegarde CSV pour Power BI (plus facile pour certains utilisateurs)
    if local_mode:
        csv_path = f"/app/data/gold_csv/{table_name}"
    else:
        # On sauvegarde aussi sur le système de fichiers local du container
        # pour que Power BI Desktop sur Windows puisse y accéder facilement
        # si on monte un volume (ce qu'on fait dans docker-compose)
        csv_path = f"/app/data/gold/{table_name}_csv"
        
    df.coalesce(1).write \
        .format("csv") \
        .mode("overwrite") \
        .option("header", "true") \
        .save(csv_path)


def run_analytics_pipeline(spark: SparkSession, local_mode: bool = False):
    """Exécute l'ensemble du pipeline analytique."""
    start_time = datetime.now()
    
    logger.info("=" * 55)
    logger.info("🚀 PIPELINE ANALYTICS — Silver → Gold")
    logger.info("=" * 55)
    
    # 1. Chargement
    load_silver_data(spark, local_mode)
    
    # 2. Calcul et sauvegarde
    tables = {
        'gold_kpis_global':       compute_global_kpis(spark),
        'gold_sales_by_date':     compute_sales_by_date(spark),
        'gold_sales_by_category': compute_sales_by_category(spark),
        'gold_sales_by_city':     compute_sales_by_city(spark),
        'gold_top_customers':     compute_top_customers(spark),
        'gold_payment_stats':     compute_payment_stats(spark)
    }
    
    logger.info("\n💾 Écriture des tables Gold...")
    for name, df in tables.items():
        save_gold_table(df, name, local_mode)
        
    # 3. Rapport final
    duration = (datetime.now() - start_time).total_seconds()
    
    print()
    logger.info("=" * 55)
    logger.info("📊 RAPPORT ANALYTICS FINAL")
    logger.info(f"   Durée totale    : {duration:.1f}s")
    logger.info(f"   Tables générées : {len(tables)}")
    logger.info(f"   Chemin Gold     : {GOLD_PATH}")
    logger.info("=" * 55)


# ================================================================
# POINT D'ENTRÉE
# ================================================================

def parse_arguments():
    parser = argparse.ArgumentParser(description="Smart Retail Analytics — Spark SQL")
    parser.add_argument('--local', action='store_true', help='Mode local (fichiers locaux)')
    return parser.parse_args()


def main():
    print()
    print("=" * 60)
    print("  📈 SMART RETAIL ANALYTICS — Spark SQL Analytics")
    print("  Pipeline : MinIO Silver → MinIO Gold (KPIs)")
    print("=" * 60)
    print()

    args = parse_arguments()
    ensure_buckets(['gold'])

    spark = create_spark_session(
        app_name="SmartRetailAnalytics-SQL",
        master=os.getenv('SPARK_MASTER_URL', 'spark://spark-master:7077')
    )

    try:
        run_analytics_pipeline(spark, args.local)
        
        print()
        print("=" * 60)
        print("  ✅ Analytics terminé avec succès !")
        print("  Prochaine étape → Machine Learning (Spark MLlib)")
        print("  → spark-submit /app/spark/ml_model.py")
        print("=" * 60)
        print()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
