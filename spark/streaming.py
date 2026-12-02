"""
================================================================
SMART RETAIL ANALYTICS — Spark Structured Streaming
================================================================
RÔLE DE CE FICHIER :
    Ce script constitue la couche de traitement temps réel
    du pipeline Big Data. Il :

        1. Se connecte à Apache Kafka
        2. Consomme le topic 'ecommerce_orders' en continu
        3. Parse chaque message JSON
        4. Valide et enrichit les données
        5. Calcule le montant total (quantité × prix)
        6. Écrit les données en Parquet dans MinIO Bronze

    C'est la première étape après Kafka dans le pipeline.
    La sortie (Bronze) sera ensuite traitée par Spark Batch.

SPARK STRUCTURED STREAMING — CONCEPTS CLÉS :
    • Micro-batch  : Traitement par petits lots toutes les N secondes
    • Trigger      : Fréquence des micro-batches (10 secondes ici)
    • Checkpoint   : Point de reprise en cas de panne
    • Output Mode  : 'append' = écrire seulement les nouvelles lignes
    • Watermark    : Gestion des données tardives

ARCHITECTURE STREAMING :
    Kafka Topic → readStream → DataFrame → transformations
               → writeStream → Parquet → MinIO Bronze

EXÉCUTION :
    # Depuis Docker (recommandé)
    docker exec spark-master spark-submit \
        /app/spark/streaming.py

    # Avec durée limitée (pour les tests : 60 secondes)
    docker exec spark-master spark-submit \
        /app/spark/streaming.py --duration 60

    # En mode local (pour développement)
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 \
        spark/streaming.py

ERREURS FRÉQUENTES :
    ❌ AnalysisException: Failed to find data source: kafka
       Solution : Ajouter les JARs Kafka (déjà dans le Dockerfile)

    ❌ Connection refused kafka:29092
       Solution : docker-compose up -d kafka && attendre 30s

    ❌ java.io.IOException: No bucket named 'bronze'
       Solution : docker-compose run minio-init (ou créer manuellement)

    ❌ Checkpoint corrupt
       Solution : Supprimer s3a://checkpoints/ et relancer
================================================================
"""

import os
import sys
import json
import argparse
import signal
from datetime import datetime
from loguru import logger

# PySpark imports
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp,
    when, lit, round as spark_round,
    current_timestamp, year, month, dayofmonth,
    coalesce, expr
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType,
    TimestampType, BooleanType
)

# Utilitaires du projet
sys.path.insert(0, os.path.dirname(__file__))
from spark_utils import (
    create_spark_session,
    ensure_buckets,
    KAFKA_SERVERS, KAFKA_TOPIC,
    BRONZE_PATH, CHECKPOINT_PATH
)

# ---------------------------------------------------------------
# CONFIGURATION DU LOGGER
# ---------------------------------------------------------------
logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>STREAMING</cyan> | {message}",
    colorize=True,
    level="INFO"
)

# Compteur de micro-batches
batch_counter = {'count': 0, 'total_rows': 0}


# ================================================================
# SCHÉMA JSON DES MESSAGES KAFKA
# ================================================================

def get_order_schema() -> StructType:
    """
    Définit le schéma attendu pour les messages JSON Kafka.

    POURQUOI UN SCHÉMA EXPLICITE ?
    Spark peut inférer le schéma automatiquement, mais cela :
    - Ralentit le démarrage (lecture de tous les messages)
    - Peut créer des types incorrects (ex: prix comme String)
    - N'est pas fiable en production

    Avec un schéma explicite, Spark :
    - Valide chaque message reçu
    - Caste automatiquement les types
    - Ignore les champs inconnus

    Returns:
        StructType définissant le schéma complet d'une commande
    """
    return StructType([
        # Identifiants
        StructField("order_id",                 StringType(),  True),
        StructField("customer_id",              StringType(),  True),

        # Localisation
        StructField("customer_city",            StringType(),  True),
        StructField("customer_state",           StringType(),  True),
        StructField("customer_lat",             DoubleType(),  True),
        StructField("customer_lon",             DoubleType(),  True),

        # Produit
        StructField("product_category",         StringType(),  True),
        StructField("product_category_display", StringType(),  True),
        StructField("product_name",             StringType(),  True),

        # Commande
        StructField("quantity",                 IntegerType(), True),
        StructField("price",                    DoubleType(),  True),
        StructField("freight_value",            DoubleType(),  True),
        StructField("total_amount",             DoubleType(),  True),
        StructField("total_with_freight",       DoubleType(),  True),

        # Paiement
        StructField("payment_type",             StringType(),  True),
        StructField("payment_installments",     IntegerType(), True),
        StructField("payment_value",            DoubleType(),  True),

        # Statut
        StructField("order_status",             StringType(),  True),

        # Vendeur & Avis
        StructField("seller_id",               StringType(),  True),
        StructField("review_score",             DoubleType(),  True),
        StructField("delivery_time",            IntegerType(), True),

        # Dates
        StructField("order_purchase_timestamp", StringType(),  True),
        StructField("estimated_delivery_date",  StringType(),  True),

        # Dimensions temporelles
        StructField("order_year",               IntegerType(), True),
        StructField("order_month",              IntegerType(), True),
        StructField("order_week",               IntegerType(), True),
        StructField("order_day_of_week",        StringType(),  True),

        # Métadonnées (ajoutées par le Producer)
        StructField("_metadata",               StructType([
            StructField("timestamp_ingestion", StringType(), True),
            StructField("source",              StringType(), True),
            StructField("pipeline_version",    StringType(), True),
            StructField("topic",               StringType(), True),
        ]), True),
    ])


# ================================================================
# TRANSFORMATIONS STREAMING
# ================================================================

def parse_kafka_messages(raw_df):
    """
    Étape 1 : Parser les messages bruts Kafka.

    Les messages Kafka arrivant sous forme :
    - key   : bytes (order_id)
    - value : bytes (JSON de la commande)
    - offset, partition, timestamp : métadonnées Kafka

    On décode le value bytes → JSON → DataFrame structuré.

    Args:
        raw_df : DataFrame brut de Kafka (bytes)

    Returns:
        DataFrame avec le JSON parsé en colonnes structurées
    """
    schema = get_order_schema()

    parsed_df = raw_df.select(
        # Décoder la clé (order_id)
        col("key").cast(StringType()).alias("kafka_key"),

        # Décoder la valeur JSON
        # from_json() transforme un string JSON en struct Spark
        from_json(
            col("value").cast(StringType()),
            schema
        ).alias("data"),

        # Garder les métadonnées Kafka (utiles pour le debug)
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
    )

    # Aplatir la struct "data" en colonnes séparées
    # data.order_id → order_id, data.price → price, etc.
    flattened_df = parsed_df.select(
        col("data.*"),                        # Toutes les colonnes du JSON
        col("kafka_key"),
        col("kafka_topic"),
        col("kafka_partition"),
        col("kafka_offset"),
        col("kafka_timestamp"),
    )

    return flattened_df


def apply_transformations(df):
    """
    Étape 2 : Appliquer les transformations métier.

    Transformations appliquées :
    1. Conversion de la date de commande en Timestamp
    2. (Re)calcul du montant total (sécurité si absent)
    3. Ajout de l'heure d'ingestion dans Bronze
    4. Validation basique (filter les lignes sans order_id)
    5. Partitionnement : ajout année/mois/jour pour les fichiers Parquet

    POURQUOI CALCULER LE TOTAL ICI ?
    Le Producer calcule déjà total_amount, mais on le recalcule
    ici comme vérification. Dans un vrai système, le calcul
    officiel doit se faire du côté du consommateur (Spark),
    pas du producteur.

    Args:
        df : DataFrame parsé

    Returns:
        DataFrame transformé prêt pour Bronze
    """
    # -------------------------------------------------------
    # 1. FILTRAGE DES LIGNES INVALIDES
    # -------------------------------------------------------
    # On ne traite que les lignes qui ont un order_id valide
    df = df.filter(
        col("order_id").isNotNull() &
        (col("order_id") != "")
    )

    # -------------------------------------------------------
    # 2. CONVERSION DE LA DATE
    # -------------------------------------------------------
    # La date arrive comme String : "2020-01-15 14:32:00"
    # On la convertit en TimestampType pour les analyses temporelles
    df = df.withColumn(
        "order_timestamp",
        to_timestamp(
            col("order_purchase_timestamp"),
            "yyyy-MM-dd HH:mm:ss"
        )
    )

    # -------------------------------------------------------
    # 3. RECALCUL DU MONTANT TOTAL (vérification)
    # -------------------------------------------------------
    # total_amount = quantity × price (arrondi à 2 décimales)
    df = df.withColumn(
        "total_amount_verified",
        spark_round(
            coalesce(col("quantity"), lit(0)).cast(DoubleType()) *
            coalesce(col("price"), lit(0.0)),
            2
        )
    )

    # total_with_freight = total + frais de livraison
    df = df.withColumn(
        "total_with_freight_verified",
        spark_round(
            col("total_amount_verified") +
            coalesce(col("freight_value"), lit(0.0)),
            2
        )
    )

    # -------------------------------------------------------
    # 4. CLASSIFICATION PAR VALEUR DE COMMANDE
    # -------------------------------------------------------
    df = df.withColumn(
        "order_value_segment",
        when(col("total_with_freight_verified") >= 500, "High Value")
        .when(col("total_with_freight_verified") >= 100, "Medium Value")
        .otherwise("Low Value")
    )

    # -------------------------------------------------------
    # 5. MÉTADONNÉES D'INGESTION BRONZE
    # -------------------------------------------------------
    df = df.withColumn(
        "ingestion_timestamp", current_timestamp()
    ).withColumn(
        "bronze_layer", lit("bronze")
    ).withColumn(
        "pipeline_version", lit("1.0.0")
    )

    # -------------------------------------------------------
    # 6. COLONNES DE PARTITIONNEMENT
    # -------------------------------------------------------
    # Le partitionnement par année/mois permet des lectures
    # sélectives très rapides dans Spark (partition pruning)
    df = df.withColumn(
        "ingest_year",  year(col("ingestion_timestamp"))
    ).withColumn(
        "ingest_month", month(col("ingestion_timestamp"))
    ).withColumn(
        "ingest_day",   dayofmonth(col("ingestion_timestamp"))
    )

    return df


# ================================================================
# CALLBACK PAR MICRO-BATCH
# ================================================================

def process_batch(batch_df, batch_id: int):
    """
    Fonction appelée pour CHAQUE micro-batch Spark Streaming.

    Spark Structured Streaming divise le flux en micro-batches.
    Chaque micro-batch est traité comme un DataFrame classique.

    Cette fonction :
    1. Compte les lignes reçues
    2. Affiche des statistiques
    3. Écrit les données en Parquet dans MinIO Bronze

    Args:
        batch_df : DataFrame du micro-batch courant
        batch_id : Identifiant du batch (0, 1, 2, ...)
    """
    batch_counter['count'] += 1
    n_rows = batch_df.count()
    batch_counter['total_rows'] += n_rows

    if n_rows == 0:
        logger.debug(f"Batch {batch_id} vide, ignoré")
        return

    logger.info(f"{'─'*55}")
    logger.info(f"📦 MICRO-BATCH #{batch_id}")
    logger.info(f"   Lignes reçues : {n_rows:,}")
    logger.info(f"   Total cumulé  : {batch_counter['total_rows']:,}")

    # -------------------------------------------------------
    # STATISTIQUES DU BATCH
    # -------------------------------------------------------
    try:
        stats = batch_df.agg(
            spark_round(
                col("total_with_freight_verified").cast(DoubleType()),
                2
            ).alias("total")
        )
        # Afficher quelques lignes clés
        logger.info(f"\n   Aperçu du batch :")
        batch_df.select(
            "order_id", "customer_city",
            "product_category", "total_with_freight_verified",
            "order_value_segment"
        ).show(3, truncate=40)

    except Exception as e:
        logger.warning(f"Stats non disponibles : {e}")

    # -------------------------------------------------------
    # ÉCRITURE EN PARQUET DANS MINIO BRONZE
    # -------------------------------------------------------
    try:
        logger.info(f"   💾 Écriture Bronze → {BRONZE_PATH}")

        # Sélection des colonnes à persister en Bronze
        # On garde TOUTES les colonnes (données brutes + métadonnées)
        batch_df.write \
            .format("parquet") \
            .mode("append") \
            .option("compression", "snappy") \
            .partitionBy("ingest_year", "ingest_month") \
            .save(BRONZE_PATH)

        logger.success(f"   ✅ Batch #{batch_id} écrit dans Bronze")

    except Exception as e:
        logger.error(f"   ❌ Erreur écriture Bronze : {e}")
        # En production : envoyer dans la Dead Letter Queue (DLQ)


# ================================================================
# PIPELINE STREAMING PRINCIPAL
# ================================================================

def run_streaming_pipeline(spark: SparkSession,
                            duration_seconds: int = None):
    """
    Lance le pipeline Spark Structured Streaming.

    Étapes du pipeline :
    1. Lire depuis Kafka (readStream)
    2. Parser les messages JSON
    3. Appliquer les transformations
    4. Écrire dans MinIO Bronze (writeStream)
    5. Attendre (jusqu'à interruption ou durée dépassée)

    Args:
        spark            : SparkSession configurée
        duration_seconds : Durée max d'exécution (None = infini)
    """
    logger.info("=" * 55)
    logger.info("🚀 DÉMARRAGE DU PIPELINE STREAMING")
    logger.info(f"   Kafka       : {KAFKA_SERVERS}")
    logger.info(f"   Topic       : {KAFKA_TOPIC}")
    logger.info(f"   Bronze Path : {BRONZE_PATH}")
    logger.info(f"   Checkpoint  : {CHECKPOINT_PATH}")
    logger.info(f"   Durée max   : {duration_seconds or 'infini'}s")
    logger.info("=" * 55)
    print()

    # -------------------------------------------------------
    # ÉTAPE 1 : LECTURE DEPUIS KAFKA
    # -------------------------------------------------------
    logger.info("📡 Connexion au topic Kafka...")

    # readStream crée un DataFrame de streaming (flux infini)
    # Chaque "ligne" est un message Kafka
    raw_stream = spark.readStream \
        .format("kafka") \
        \
        .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
        \
        .option("subscribe", KAFKA_TOPIC) \
        \
        .option("startingOffsets", "latest") \
        \
        .option("maxOffsetsPerTrigger", 1000) \
        \
        .option("kafka.group.id", "spark-streaming-bronze") \
        \
        .option("failOnDataLoss", "false") \
        \
        .option("kafka.session.timeout.ms", "30000") \
        .option("kafka.request.timeout.ms", "60000") \
        \
        .load()

    logger.success("✅ Connexion Kafka établie")
    logger.info(f"   Schéma brut Kafka : {raw_stream.schema.simpleString()}")

    # -------------------------------------------------------
    # ÉTAPE 2 : PARSING DES MESSAGES JSON
    # -------------------------------------------------------
    logger.info("🔄 Parsing des messages JSON...")
    parsed_stream = parse_kafka_messages(raw_stream)

    # -------------------------------------------------------
    # ÉTAPE 3 : TRANSFORMATIONS MÉTIER
    # -------------------------------------------------------
    logger.info("⚙️  Application des transformations...")
    transformed_stream = apply_transformations(parsed_stream)

    # -------------------------------------------------------
    # ÉTAPE 4 : ÉCRITURE EN STREAMING (Bronze)
    # -------------------------------------------------------
    logger.info("💾 Configuration de l'écriture Bronze...")

    query = transformed_stream.writeStream \
        \
        .foreachBatch(process_batch) \
        \
        .outputMode("append") \
        \
        .trigger(processingTime="10 seconds") \
        \
        .option("checkpointLocation", CHECKPOINT_PATH) \
        \
        .queryName("BronzeIngestion") \
        \
        .start()

    logger.success("✅ Query Streaming démarrée !")
    logger.info(f"   Query ID    : {query.id}")
    logger.info(f"   Query Name  : {query.name}")
    logger.info("   Appuyez Ctrl+C pour arrêter proprement")
    print()

    # -------------------------------------------------------
    # ÉTAPE 5 : ATTENTE ET MONITORING
    # -------------------------------------------------------
    try:
        if duration_seconds:
            logger.info(f"⏳ Streaming actif pendant {duration_seconds}s...")
            query.awaitTermination(duration_seconds)
            logger.info(f"⏰ Durée maximale atteinte ({duration_seconds}s)")
            query.stop()
        else:
            logger.info("⏳ Streaming actif (Ctrl+C pour arrêter)...")
            query.awaitTermination()

    except KeyboardInterrupt:
        logger.info("⛔ Arrêt demandé par l'utilisateur")
        query.stop()

    finally:
        # Rapport final
        elapsed = query.lastProgress.get('timestamp') if query.lastProgress else 'N/A'

        print()
        logger.info("=" * 55)
        logger.info("📊 RAPPORT STREAMING FINAL")
        logger.info(f"   Micro-batches traités : {batch_counter['count']}")
        logger.info(f"   Lignes totales        : {batch_counter['total_rows']:,}")
        logger.info(f"   Données écrites dans  : {BRONZE_PATH}")
        logger.info("=" * 55)


# ================================================================
# MONITORING ALTERNATIF (CONSOLE)
# ================================================================

def run_console_streaming(spark: SparkSession, duration_seconds: int = 30):
    """
    Version de monitoring console du streaming (pour le débogage).

    Au lieu d'écrire dans MinIO, affiche les résultats
    directement dans la console. Utile pour tester sans MinIO.

    Args:
        spark            : SparkSession
        duration_seconds : Durée d'exécution
    """
    logger.info("🖥️  MODE CONSOLE (debug uniquement)")

    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 10) \
        .load()

    parsed = parse_kafka_messages(raw_stream)
    transformed = apply_transformations(parsed)

    # Affichage dans la console
    query = transformed.select(
        "order_id", "customer_city", "product_category",
        "total_with_freight_verified", "order_value_segment",
        "kafka_partition", "kafka_offset"
    ).writeStream \
        .format("console") \
        .outputMode("append") \
        .option("truncate", "false") \
        .option("numRows", "5") \
        .trigger(processingTime="10 seconds") \
        .start()

    query.awaitTermination(duration_seconds)
    query.stop()
    logger.info("Mode console terminé")


# ================================================================
# POINT D'ENTRÉE
# ================================================================

def parse_arguments():
    """Parse les arguments CLI."""
    parser = argparse.ArgumentParser(
        description="Smart Retail Analytics — Spark Streaming Bronze",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples :
  # Streaming infini (production)
  spark-submit /app/spark/streaming.py

  # Streaming limité (test : 60 secondes)
  spark-submit /app/spark/streaming.py --duration 60

  # Mode console (debug, sans MinIO)
  spark-submit /app/spark/streaming.py --console --duration 30
        """
    )

    parser.add_argument(
        "--duration", type=int, default=None,
        help="Durée max en secondes (défaut: infini)"
    )
    parser.add_argument(
        "--console", action="store_true",
        help="Mode debug : affiche dans la console plutôt que MinIO"
    )
    parser.add_argument(
        "--topic", type=str, default=KAFKA_TOPIC,
        help=f"Topic Kafka (défaut: {KAFKA_TOPIC})"
    )

    return parser.parse_args()


def main():
    """Point d'entrée principal."""

    print()
    print("=" * 60)
    print("  ⚡ SMART RETAIL ANALYTICS — Spark Streaming")
    print("  Pipeline : Kafka → Spark → MinIO Bronze")
    print("=" * 60)
    print()

    args = parse_arguments()

    # -------------------------------------------------------
    # CRÉATION DES BUCKETS MINIO (si pas déjà créés)
    # -------------------------------------------------------
    logger.info("Vérification des buckets MinIO...")
    ensure_buckets(['bronze', 'silver', 'gold', 'checkpoints'])

    # -------------------------------------------------------
    # CRÉATION DE LA SESSION SPARK
    # -------------------------------------------------------
    spark = create_spark_session(
        app_name="SmartRetailAnalytics-Streaming",
        master=os.getenv('SPARK_MASTER_URL', 'spark://spark-master:7077')
    )

    try:
        if args.console:
            # Mode debug : console
            run_console_streaming(spark, args.duration or 30)
        else:
            # Mode production : MinIO Bronze
            run_streaming_pipeline(spark, args.duration)

    finally:
        logger.info("Fermeture de la SparkSession...")
        spark.stop()
        logger.success("✅ Session Spark fermée proprement")

        print()
        print("=" * 60)
        print("  Streaming terminé !")
        print("  Prochaine étape → Spark Batch (Silver)")
        print("  → spark-submit /app/spark/batch_processing.py")
        print("=" * 60)
        print()


if __name__ == "__main__":
    main()
