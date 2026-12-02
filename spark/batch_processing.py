"""
================================================================
SMART RETAIL ANALYTICS — Spark Batch Processing (Bronze → Silver)
================================================================
RÔLE DE CE FICHIER :
    Traitement par lot (Batch) des données de la couche Bronze.
    Lit toutes les données Parquet de MinIO Bronze,
    applique un pipeline de nettoyage complet,
    et écrit les données propres dans MinIO Silver.

TRANSFORMATIONS APPLIQUÉES :
    1. Suppression des doublons (order_id unique)
    2. Suppression des nulls critiques
    3. Imputation des nulls non critiques
    4. Conversion des types (String → Double, Int, Timestamp)
    5. Normalisation des chaînes (casse, espaces)
    6. Conversion et enrichissement des dates
    7. Ajout de colonnes calculées (totaux, flags, segments)
    8. Validation finale de la qualité

DIFFÉRENCE STREAMING vs BATCH :
    • Streaming : traite les données AU MOMENT où elles arrivent
      (micro-batch de 10 secondes → Bronze)
    • Batch     : traite TOUTES les données en une fois
      (Bronze → Silver : nettoyage complet)

EXÉCUTION :
    docker exec spark-master spark-submit /app/spark/batch_processing.py

    # Ou en local :
    spark-submit spark/batch_processing.py

    # Pour lire depuis un chemin local (au lieu de MinIO) :
    spark-submit spark/batch_processing.py --local

ERREURS FRÉQUENTES :
    ❌ Path not found: s3a://bronze/orders/
       Solution : Lancer le streaming d'abord (streaming.py)
       Ou utiliser --local pour lire data/raw/

    ❌ OutOfMemoryError
       Solution : Réduire les partitions avec --partitions 4

    ❌ AnalysisException: cannot resolve column
       Solution : Vérifier que Bronze contient les bonnes colonnes
================================================================
"""

import os
import sys
import argparse
import json
from datetime import datetime
from loguru import logger

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, count, lit

# Imports depuis le projet
sys.path.insert(0, os.path.dirname(__file__))
from spark_utils import (
    create_spark_session,
    ensure_buckets,
    save_parquet_to_minio,
    log_dataframe_info,
    BRONZE_PATH, SILVER_PATH
)
from transformations import apply_silver_transformations

# ---------------------------------------------------------------
# LOGGER
# ---------------------------------------------------------------
logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>BATCH</cyan> | {message}",
    colorize=True,
    level="INFO"
)


# ================================================================
# LECTURE DES DONNÉES BRONZE
# ================================================================

def read_bronze_data(spark: SparkSession,
                     local_mode: bool = False,
                     local_path: str = None) -> DataFrame:
    """
    Lit les données de la couche Bronze (Parquet) depuis MinIO.

    En mode local, lit directement depuis le fichier CSV
    (utile si MinIO n'est pas disponible ou pour les tests).

    Args:
        spark      : SparkSession configurée
        local_mode : Si True, lit le CSV local
        local_path : Chemin du CSV local

    Returns:
        DataFrame avec toutes les données Bronze
    """
    if local_mode and local_path:
        logger.info(f"📂 Lecture locale : {local_path}")

        # Lecture CSV avec inférence de schéma
        df = spark.read \
            .format("csv") \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("encoding", "UTF-8") \
            .load(local_path)

        logger.success(f"✅ CSV local chargé : {df.count():,} lignes, {len(df.columns)} colonnes")
        return df

    else:
        logger.info(f"📡 Lecture MinIO Bronze : {BRONZE_PATH}")

        try:
            df = spark.read \
                .format("parquet") \
                .load(BRONZE_PATH)

            n_rows = df.count()
            logger.success(f"✅ Bronze chargé : {n_rows:,} lignes, {len(df.columns)} colonnes")
            return df

        except Exception as e:
            logger.error(f"❌ Erreur lecture Bronze : {e}")
            logger.warning("💡 Conseil : Lancez d'abord le streaming ou utilisez --local")
            raise


# ================================================================
# SÉLECTION DES COLONNES SILVER
# ================================================================

def select_silver_columns(df: DataFrame) -> DataFrame:
    """
    Sélectionne et ordonne les colonnes pertinentes pour Silver.

    La couche Silver ne conserve que les colonnes utiles
    pour les analyses et le ML. Les colonnes de débogage
    (kafka_offset, kafka_partition...) sont supprimées.

    Args:
        df : DataFrame après transformations

    Returns:
        DataFrame avec uniquement les colonnes Silver
    """
    silver_columns = [
        # === IDENTIFIANTS ===
        'order_id',
        'customer_id',
        'seller_id',

        # === LOCALISATION CLIENT ===
        'customer_city',
        'customer_state',
        'customer_lat',
        'customer_lon',

        # === PRODUIT ===
        'product_category',
        'product_category_display',
        'product_name',

        # === QUANTITÉS & PRIX ===
        'quantity',
        'price',
        'freight_value',
        'total_amount',
        'total_with_freight',
        'freight_ratio',

        # === PAIEMENT ===
        'payment_type',
        'payment_installments',
        'payment_value',

        # === STATUT ===
        'order_status',

        # === SATISFACTION ===
        'review_score',
        'delivery_time',
        'delivery_score',

        # === DATES (originales) ===
        'order_purchase_timestamp',

        # === DATES (converties et enrichies) ===
        'order_timestamp',
        'order_date',
        'order_year',
        'order_month',
        'order_quarter',
        'order_week',
        'order_day',
        'order_hour',
        'order_dayofweek',
        'order_day_of_week',
        'order_month_name',
        'order_year_month',
        'order_season',
        'time_of_day',

        # === FEATURES CALCULÉES ===
        'is_high_value',
        'has_installments',
        'is_fast_delivery',
        'is_satisfied',
        'order_value_category',
    ]

    # Ne garder que les colonnes qui existent dans le DataFrame
    existing_cols = [c for c in silver_columns if c in df.columns]
    missing_cols = [c for c in silver_columns if c not in df.columns]

    if missing_cols:
        logger.warning(f"   Colonnes manquantes (ignorées) : {missing_cols}")

    logger.info(f"   Colonnes Silver sélectionnées : {len(existing_cols)}/{len(silver_columns)}")

    return df.select(existing_cols)


# ================================================================
# STATISTIQUES SILVER
# ================================================================

def compute_silver_stats(df: DataFrame) -> dict:
    """
    Calcule les statistiques de la couche Silver.

    Ces statistiques sont utiles pour :
    - Vérifier la cohérence des données
    - Documenter la couche Silver
    - Détecter les anomalies

    Args:
        df : DataFrame Silver

    Returns:
        Dictionnaire de statistiques
    """
    logger.info("📊 Calcul des statistiques Silver...")

    stats = {}

    # Statistiques de base
    stats['total_orders'] = df.count()
    stats['unique_customers'] = df.select('customer_id').distinct().count()
    stats['unique_sellers'] = df.select('seller_id').distinct().count()
    stats['unique_cities'] = df.select('customer_city').distinct().count()
    stats['unique_categories'] = df.select('product_category').distinct().count()

    # Statistiques financières (via Spark SQL)
    from pyspark.sql.functions import sum as spark_sum, avg, min as spark_min, max as spark_max
    financial = df.agg(
        spark_sum('total_with_freight').alias('total_revenue'),
        avg('total_with_freight').alias('avg_order_value'),
        spark_min('price').alias('min_price'),
        spark_max('price').alias('max_price'),
        avg('review_score').alias('avg_review'),
        avg('delivery_time').alias('avg_delivery_days'),
    ).first()

    stats['total_revenue']     = round(financial['total_revenue'] or 0, 2)
    stats['avg_order_value']   = round(financial['avg_order_value'] or 0, 2)
    stats['min_price']         = round(financial['min_price'] or 0, 2)
    stats['max_price']         = round(financial['max_price'] or 0, 2)
    stats['avg_review']        = round(financial['avg_review'] or 0, 2)
    stats['avg_delivery_days'] = round(financial['avg_delivery_days'] or 0, 1)

    # Affichage
    logger.info(f"   Commandes totales   : {stats['total_orders']:,}")
    logger.info(f"   Clients uniques     : {stats['unique_customers']:,}")
    logger.info(f"   Vendeurs            : {stats['unique_sellers']:,}")
    logger.info(f"   CA total            : {stats['total_revenue']:,.2f} €")
    logger.info(f"   Panier moyen        : {stats['avg_order_value']:.2f} €")
    logger.info(f"   Prix min/max        : {stats['min_price']:.2f} / {stats['max_price']:.2f} €")
    logger.info(f"   Note moyenne        : {stats['avg_review']:.2f}/5")
    logger.info(f"   Délai livraison moy.: {stats['avg_delivery_days']:.1f} jours")

    return stats


# ================================================================
# PIPELINE PRINCIPAL
# ================================================================

def run_batch_pipeline(spark: SparkSession,
                       local_mode: bool = False,
                       local_path: str = None,
                       n_partitions: int = 8):
    """
    Lance le pipeline Batch complet Bronze → Silver.

    Étapes :
    1. Lecture des données Bronze
    2. Application des transformations (transformations.py)
    3. Sélection des colonnes Silver
    4. Calcul des statistiques
    5. Repartitionnement optimisé
    6. Écriture Parquet dans MinIO Silver

    Args:
        spark         : SparkSession
        local_mode    : Lire depuis CSV local si True
        local_path    : Chemin du CSV local
        n_partitions  : Nombre de partitions Parquet
    """
    start_time = datetime.now()

    logger.info("=" * 55)
    logger.info("🚀 PIPELINE BATCH — Bronze → Silver")
    logger.info(f"   Source    : {'Local CSV' if local_mode else 'MinIO Bronze'}")
    logger.info(f"   Dest.     : MinIO Silver ({SILVER_PATH})")
    logger.info(f"   Partitions: {n_partitions}")
    logger.info("=" * 55)

    # -------------------------------------------------------
    # ÉTAPE 1 : Lecture Bronze
    # -------------------------------------------------------
    logger.info("\n📖 ÉTAPE 1/6 — Lecture des données Bronze...")
    df_bronze = read_bronze_data(spark, local_mode, local_path)

    logger.info(f"   Schéma Bronze :")
    df_bronze.printSchema()

    # -------------------------------------------------------
    # ÉTAPE 2 : Transformations (Bronze → Silver)
    # -------------------------------------------------------
    logger.info("\n⚙️  ÉTAPE 2/6 — Transformations Bronze → Silver...")
    df_silver, quality_metrics = apply_silver_transformations(df_bronze)

    # -------------------------------------------------------
    # ÉTAPE 3 : Sélection des colonnes Silver
    # -------------------------------------------------------
    logger.info("\n🔍 ÉTAPE 3/6 — Sélection des colonnes Silver...")
    df_silver = select_silver_columns(df_silver)

    # -------------------------------------------------------
    # ÉTAPE 4 : Statistiques
    # -------------------------------------------------------
    logger.info("\n📊 ÉTAPE 4/6 — Calcul des statistiques...")
    stats = compute_silver_stats(df_silver)

    # -------------------------------------------------------
    # ÉTAPE 5 : Repartitionnement
    # -------------------------------------------------------
    logger.info(f"\n⚡ ÉTAPE 5/6 — Repartitionnement ({n_partitions} partitions)...")
    # Repartitionner pour équilibrer la charge entre les fichiers Parquet
    df_silver = df_silver.repartition(n_partitions)

    # -------------------------------------------------------
    # ÉTAPE 6 : Écriture Silver
    # -------------------------------------------------------
    logger.info(f"\n💾 ÉTAPE 6/6 — Écriture dans MinIO Silver...")
    logger.info(f"   Chemin : {SILVER_PATH}")

    df_silver.write \
        .format("parquet") \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .partitionBy("order_year", "order_month") \
        .save(SILVER_PATH)

    logger.success(f"✅ Silver écrit avec succès : {SILVER_PATH}")

    # -------------------------------------------------------
    # RAPPORT FINAL
    # -------------------------------------------------------
    duration = (datetime.now() - start_time).total_seconds()

    print()
    logger.info("=" * 55)
    logger.info("📊 RAPPORT BATCH FINAL")
    logger.info(f"   Durée totale         : {duration:.1f}s")
    logger.info(f"   Lignes Silver        : {stats['total_orders']:,}")
    logger.info(f"   CA total             : {stats['total_revenue']:,.2f} €")
    logger.info(f"   Qualité données      : {quality_metrics['overall_quality']}%")
    logger.info(f"   Partitions créées    : {n_partitions}")
    logger.info(f"   Chemin Silver        : {SILVER_PATH}")
    logger.info("=" * 55)

    return df_silver, stats


# ================================================================
# POINT D'ENTRÉE
# ================================================================

def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Smart Retail Analytics — Spark Batch Bronze → Silver",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples :
  # Lecture depuis MinIO Bronze (mode normal)
  spark-submit /app/spark/batch_processing.py

  # Lecture depuis CSV local (mode test)
  spark-submit /app/spark/batch_processing.py --local

  # Avec 4 partitions (machine peu puissante)
  spark-submit /app/spark/batch_processing.py --partitions 4
        """
    )
    parser.add_argument('--local', action='store_true',
                        help='Lire depuis CSV local (data/raw/) au lieu de MinIO')
    parser.add_argument('--partitions', type=int, default=8,
                        help='Nombre de partitions Parquet (défaut: 8)')
    parser.add_argument('--data-path', type=str,
                        default='/app/data/raw/ecommerce_data.csv',
                        help='Chemin CSV local si --local est activé')
    return parser.parse_args()


def main():
    print()
    print("=" * 60)
    print("  🔄 SMART RETAIL ANALYTICS — Spark Batch Processing")
    print("  Pipeline : MinIO Bronze → MinIO Silver")
    print("=" * 60)
    print()

    args = parse_arguments()

    # Vérifier les buckets
    ensure_buckets(['bronze', 'silver', 'gold', 'checkpoints'])

    # Créer la session Spark
    spark = create_spark_session(
        app_name="SmartRetailAnalytics-Batch",
        master=os.getenv('SPARK_MASTER_URL', 'spark://spark-master:7077')
    )

    try:
        df_silver, stats = run_batch_pipeline(
            spark=spark,
            local_mode=args.local,
            local_path=args.data_path,
            n_partitions=args.partitions
        )

        print()
        print("=" * 60)
        print("  ✅ Batch terminé avec succès !")
        print("  Prochaine étape → Spark SQL Analytics (Gold)")
        print("  → spark-submit /app/spark/analytics.py")
        print("=" * 60)
        print()

    finally:
        spark.stop()
        logger.info("SparkSession fermée")


if __name__ == "__main__":
    main()
