"""
================================================================
SMART RETAIL ANALYTICS — Utilitaires Spark Partagés
================================================================
RÔLE DE CE FICHIER :
    Fonctions utilitaires partagées entre tous les scripts Spark
    du projet (streaming, batch, analytics, ML).

    Contient :
        • create_spark_session()  : Crée une SparkSession configurée
        • get_minio_config()      : Config S3A pour MinIO
        • create_minio_client()   : Client MinIO (Python)
        • ensure_buckets()        : Crée les buckets si inexistants
        • log_dataframe_info()    : Affiche les stats d'un DataFrame
        • save_to_minio()         : Sauvegarde Parquet dans MinIO

UTILISATION :
    from spark_utils import create_spark_session, ensure_buckets
    spark = create_spark_session("MonApp")

ERREURS FRÉQUENTES :
    ❌ java.lang.NoSuchMethodError → Conflit de versions JAR
       Solution : Vérifier que tous les JARs sont cohérents

    ❌ com.amazonaws.SdkClientException → MinIO non accessible
       Solution : docker-compose up -d minio

    ❌ org.apache.hadoop.fs.s3a.AWSBadRequestException
       Solution : Vérifier MINIO_ACCESS_KEY / MINIO_SECRET_KEY
================================================================
"""

import os
import sys
from loguru import logger
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, sum as spark_sum, mean

# ---------------------------------------------------------------
# CONFIGURATION MINIO / S3A
# ---------------------------------------------------------------
MINIO_ENDPOINT   = os.getenv('MINIO_ENDPOINT', 'http://minio:9000')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY', 'minioadmin123')

# Chemins S3A vers les couches du Data Lake
BRONZE_PATH     = "s3a://bronze/orders/"
SILVER_PATH     = "s3a://silver/orders_cleaned/"
GOLD_PATH       = "s3a://gold/analytics/"
ML_MODEL_PATH   = "s3a://gold/ml_model/"
CHECKPOINT_PATH = "s3a://checkpoints/streaming/"

# Kafka
KAFKA_SERVERS   = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
KAFKA_TOPIC     = os.getenv('KAFKA_TOPIC', 'ecommerce_orders')


# ================================================================
# CRÉATION DE LA SESSION SPARK
# ================================================================

def create_spark_session(app_name: str = "SmartRetailAnalytics",
                         master: str = None,
                         enable_hive: bool = False) -> SparkSession:
    """
    Crée et retourne une SparkSession configurée pour le projet.

    La SparkSession est le point d'entrée de toute application Spark.
    Elle est configurée avec :
        • Accès à MinIO via le protocole S3A
        • Sérialisation Kryo (plus rapide que Java)
        • Compression Snappy pour Parquet
        • Logs réduits (WARN seulement)

    Args:
        app_name    : Nom de l'application (visible dans l'UI Spark)
        master      : URL du master (None = auto-détection)
        enable_hive : Activer le support Hive (pour les métadonnées)

    Returns:
        SparkSession configurée et prête à l'emploi
    """
    logger.info(f"🔥 Création de la SparkSession : {app_name}")

    # URL du master Spark
    # - spark://spark-master:7077 en cluster Docker
    # - local[*] pour tester en local (utilise tous les CPU)
    spark_master = master or os.getenv('SPARK_MASTER_URL', 'local[*]')

    # -------------------------------------------------------
    # BUILDER DE LA SESSION
    # -------------------------------------------------------
    builder = SparkSession.builder \
        .appName(app_name) \
        .master(spark_master) \
        \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "2g") \
        .config("spark.executor.cores", "2") \
        \
        .config("spark.serializer",
                "org.apache.spark.serializer.KryoSerializer") \
        \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        \
        .config("spark.ui.enabled", "true") \
        .config("spark.ui.port", "4040") \
        \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .config("spark.hadoop.fs.s3a.connection.maximum", "100") \
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "60000") \
        .config("spark.hadoop.fs.s3a.connection.timeout", "60000") \
        .config("spark.hadoop.fs.s3a.fast.upload", "true") \
        .config("spark.hadoop.fs.s3a.multipart.size", "104857600")  # 100 MB

    if enable_hive:
        builder = builder.enableHiveSupport()

    spark = builder.getOrCreate()

    # Réduire les logs Spark (WARN seulement, pas INFO ni DEBUG)
    spark.sparkContext.setLogLevel("WARN")

    logger.success(f"✅ SparkSession créée")
    logger.info(f"   Master   : {spark.sparkContext.master}")
    logger.info(f"   App ID   : {spark.sparkContext.applicationId}")
    logger.info(f"   Version  : {spark.version}")

    return spark


# ================================================================
# CLIENT MINIO (API Python)
# ================================================================

def create_minio_client():
    """
    Crée un client MinIO Python pour les opérations de gestion.

    Différence avec S3A (Hadoop) :
    - S3A : utilisé par Spark pour lire/écrire des fichiers Parquet
    - Client Python : utilisé pour créer des buckets, lister des objets

    Returns:
        Client MinIO configuré
    """
    from minio import Minio

    # Extraire l'hostname:port depuis l'URL
    endpoint = MINIO_ENDPOINT.replace('http://', '').replace('https://', '')
    secure = MINIO_ENDPOINT.startswith('https://')

    client = Minio(
        endpoint=endpoint,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=secure
    )

    logger.info(f"✅ Client MinIO créé : {endpoint}")
    return client


def ensure_buckets(bucket_names: list = None):
    """
    Crée les buckets MinIO s'ils n'existent pas.

    Les buckets sont les équivalents des "dossiers racine" dans S3/MinIO.
    Ils doivent exister avant qu'on puisse y écrire des fichiers.

    Args:
        bucket_names: Liste des buckets à créer
                      Par défaut : ['bronze', 'silver', 'gold', 'checkpoints']
    """
    if bucket_names is None:
        bucket_names = ['bronze', 'silver', 'gold', 'checkpoints']

    try:
        client = create_minio_client()

        for bucket in bucket_names:
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)
                logger.success(f"✅ Bucket créé : {bucket}")
            else:
                logger.info(f"ℹ️  Bucket existe déjà : {bucket}")

    except Exception as e:
        logger.error(f"❌ Erreur création buckets : {e}")
        logger.warning("   Les buckets seront créés automatiquement par MinIO Init")


# ================================================================
# UTILITAIRES DATAFRAME
# ================================================================

def log_dataframe_info(df: DataFrame, name: str = "DataFrame",
                       show_sample: bool = True, n_rows: int = 5):
    """
    Affiche des informations complètes sur un DataFrame Spark.

    Utile pour le débogage et la vérification des transformations.

    Args:
        df         : DataFrame Spark à analyser
        name       : Nom du DataFrame (pour les logs)
        show_sample: Afficher un échantillon des données
        n_rows     : Nombre de lignes à afficher
    """
    print()
    logger.info(f"{'='*50}")
    logger.info(f"📊 DataFrame : {name}")
    logger.info(f"{'='*50}")

    # Nombre de lignes et colonnes
    n_cols = len(df.columns)
    logger.info(f"   Colonnes : {n_cols}")
    logger.info(f"   Colonnes : {df.columns}")

    # Schéma (types des colonnes)
    logger.info(f"\n📋 Schéma :")
    df.printSchema()

    # Statistiques descriptives
    if show_sample:
        logger.info(f"\n📄 Échantillon ({n_rows} lignes) :")
        df.show(n_rows, truncate=50)

    logger.info(f"{'='*50}")
    print()


def save_parquet_to_minio(df: DataFrame,
                          path: str,
                          mode: str = "append",
                          partition_cols: list = None):
    """
    Sauvegarde un DataFrame en Parquet dans MinIO.

    Format Parquet :
    - Columnar : lecture efficace des colonnes
    - Compression Snappy : bon compromis vitesse/taille
    - Schéma embarqué : pas besoin de définir le schéma à la lecture

    Args:
        df              : DataFrame Spark à sauvegarder
        path            : Chemin S3A complet (ex: s3a://bronze/orders/)
        mode            : 'append' ou 'overwrite'
        partition_cols  : Colonnes de partitionnement (ex: ['year', 'month'])
    """
    logger.info(f"💾 Sauvegarde Parquet → {path}")
    logger.info(f"   Mode       : {mode}")
    logger.info(f"   Partitions : {partition_cols}")

    writer = df.write \
        .format("parquet") \
        .mode(mode) \
        .option("compression", "snappy")

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    writer.save(path)
    logger.success(f"✅ Données sauvegardées : {path}")
