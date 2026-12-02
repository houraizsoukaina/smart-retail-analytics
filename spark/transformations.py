"""
================================================================
SMART RETAIL ANALYTICS — Fonctions de Transformation Spark
================================================================
RÔLE DE CE FICHIER :
    Bibliothèque de fonctions de transformation réutilisables.
    Ces fonctions sont appelées par :
        • batch_processing.py  (Bronze → Silver)
        • analytics.py         (Silver → Gold)
        • ml_model.py          (prétraitement ML)

    PRINCIPE DE CONCEPTION :
    Chaque transformation est isolée dans une fonction dédiée.
    Cela permet :
        ✓ Réutilisabilité entre les scripts
        ✓ Tests unitaires indépendants
        ✓ Lisibilité et maintenabilité
        ✓ Traçabilité (chaque étape est nommée)

CONTENU :
    1. clean_nulls()           : Suppression/imputation des nulls
    2. remove_duplicates()     : Déduplication par order_id
    3. cast_types()            : Conversion des types de données
    4. convert_dates()         : Normalisation des dates
    5. add_computed_columns()  : Colonnes calculées (totaux, flags)
    6. add_time_dimensions()   : Dimensions temporelles (year/month/week)
    7. validate_data()         : Validation de la qualité des données
    8. normalize_strings()     : Nettoyage des chaînes de caractères
================================================================
"""

import sys
import os
from loguru import logger
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, round as spark_round,
    to_timestamp, year, month, weekofyear,
    dayofmonth, dayofweek, hour, quarter,
    upper, lower, trim, regexp_replace,
    coalesce, isnan, isnull, count,
    datediff, to_date, date_format,
    concat_ws, expr, monotonically_increasing_id,
    avg, stddev, percentile_approx, max as spark_max, min as spark_min
)
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType,
    TimestampType, DateType, LongType, BooleanType
)

# ---------------------------------------------------------------
# LOGGER
# ---------------------------------------------------------------
logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>TRANSFORM</cyan> | {message}",
    colorize=True,
    level="INFO"
)


# ================================================================
# 1. NETTOYAGE DES VALEURS NULLES
# ================================================================

def clean_nulls(df: DataFrame) -> DataFrame:
    """
    Traite les valeurs nulles du DataFrame.

    STRATÉGIE PAR TYPE DE COLONNE :
    - Colonnes clés (order_id, customer_id) : suppression de la ligne
    - Colonnes numériques : imputation par la médiane
    - Colonnes catégorielles : imputation par 'Unknown'
    - Colonnes de date : suppression de la ligne

    Args:
        df : DataFrame d'entrée avec potentiellement des nulls

    Returns:
        DataFrame nettoyé
    """
    initial_count = df.count()
    logger.info(f"🧹 Nettoyage des nulls — Lignes initiales : {initial_count:,}")

    # -------------------------------------------------------
    # Rapport des nulls par colonne
    # -------------------------------------------------------
    null_counts = {}
    for col_name in df.columns:
        null_count = df.filter(
            col(col_name).isNull() | isnan(col(col_name))
            if df.schema[col_name].dataType in [DoubleType(), IntegerType()]
            else col(col_name).isNull()
        ).count()
        if null_count > 0:
            null_counts[col_name] = null_count
            logger.warning(f"   Nulls dans '{col_name}' : {null_count:,} ({100*null_count/initial_count:.1f}%)")

    # -------------------------------------------------------
    # Suppression des lignes sans clé primaire
    # -------------------------------------------------------
    critical_cols = ['order_id', 'customer_id', 'order_purchase_timestamp']
    for c in critical_cols:
        if c in df.columns:
            df = df.filter(col(c).isNotNull() & (col(c) != ""))

    # -------------------------------------------------------
    # Imputation des valeurs numériques
    # -------------------------------------------------------
    # review_score : entre 1 et 5, imputation par 3.0 (neutre)
    if 'review_score' in df.columns:
        df = df.withColumn(
            'review_score',
            coalesce(col('review_score').cast(DoubleType()), lit(3.0))
        )

    # delivery_time : délai de livraison, imputation par médiane (14 jours)
    if 'delivery_time' in df.columns:
        df = df.withColumn(
            'delivery_time',
            coalesce(col('delivery_time').cast(IntegerType()), lit(14))
        )

    # price : ne doit pas être null
    if 'price' in df.columns:
        df = df.filter(col('price').isNotNull() & (col('price') > 0))

    # quantity : par défaut 1
    if 'quantity' in df.columns:
        df = df.withColumn(
            'quantity',
            coalesce(col('quantity').cast(IntegerType()), lit(1))
        )

    # freight_value : par défaut 0
    if 'freight_value' in df.columns:
        df = df.withColumn(
            'freight_value',
            coalesce(col('freight_value').cast(DoubleType()), lit(0.0))
        )

    # -------------------------------------------------------
    # Imputation des valeurs catégorielles
    # -------------------------------------------------------
    categorical_defaults = {
        'customer_city':            'Unknown City',
        'customer_state':           'XX',
        'product_category':         'other',
        'product_category_display': 'Autre',
        'payment_type':             'unknown',
        'order_status':             'unknown',
        'seller_id':               'unknown_seller',
    }

    for col_name, default_val in categorical_defaults.items():
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                coalesce(
                    when(col(col_name) == "", None).otherwise(col(col_name)),
                    lit(default_val)
                )
            )

    final_count = df.count()
    removed = initial_count - final_count
    logger.success(
        f"✅ Nulls traités — Lignes restantes : {final_count:,} "
        f"(supprimées : {removed:,})"
    )

    return df


# ================================================================
# 2. SUPPRESSION DES DOUBLONS
# ================================================================

def remove_duplicates(df: DataFrame) -> DataFrame:
    """
    Supprime les lignes dupliquées du DataFrame.

    STRATÉGIE :
    - Doublon exact : même order_id ET même timestamp
    - En cas de doublon partiel (même order_id) : garder la première occurrence
    - La déduplication se fait sur order_id (clé métier unique)

    Args:
        df : DataFrame potentiellement avec des doublons

    Returns:
        DataFrame sans doublons
    """
    initial_count = df.count()
    logger.info(f"🔁 Déduplication — Lignes initiales : {initial_count:,}")

    # Doublons exacts (toutes colonnes identiques)
    df_no_exact = df.dropDuplicates()
    exact_dups = initial_count - df_no_exact.count()

    if exact_dups > 0:
        logger.warning(f"   Doublons exacts supprimés : {exact_dups:,}")

    # Doublons par order_id (garder la première occurrence)
    # dropDuplicates(['order_id']) garde la première ligne vue
    if 'order_id' in df.columns:
        df_deduped = df_no_exact.dropDuplicates(['order_id'])
        id_dups = df_no_exact.count() - df_deduped.count()
        if id_dups > 0:
            logger.warning(f"   Doublons order_id supprimés : {id_dups:,}")
    else:
        df_deduped = df_no_exact

    final_count = df_deduped.count()
    total_removed = initial_count - final_count

    logger.success(
        f"✅ Déduplication — Lignes restantes : {final_count:,} "
        f"(doublons supprimés : {total_removed:,})"
    )

    return df_deduped


# ================================================================
# 3. CONVERSION DES TYPES
# ================================================================

def cast_types(df: DataFrame) -> DataFrame:
    """
    Convertit les colonnes au bon type de données.

    Les données CSV arrivent souvent comme StringType.
    Cette fonction convertit explicitement chaque colonne.

    POURQUOI C'EST IMPORTANT :
    - Les calculs (SUM, AVG) nécessitent des types numériques
    - Les comparaisons de dates nécessitent TimestampType
    - Le ML nécessite des DoubleType

    Args:
        df : DataFrame avec types potentiellement incorrects

    Returns:
        DataFrame avec types corrects
    """
    logger.info("🔄 Conversion des types de données...")

    type_conversions = {
        # Numériques flottants
        'price':                DoubleType(),
        'freight_value':        DoubleType(),
        'payment_value':        DoubleType(),
        'total_amount':         DoubleType(),
        'total_with_freight':   DoubleType(),
        'review_score':         DoubleType(),
        'customer_lat':         DoubleType(),
        'customer_lon':         DoubleType(),
        # Entiers
        'quantity':             IntegerType(),
        'payment_installments': IntegerType(),
        'delivery_time':        IntegerType(),
        'order_year':           IntegerType(),
        'order_month':          IntegerType(),
        'order_week':           IntegerType(),
        # Chaînes
        'order_id':             StringType(),
        'customer_id':          StringType(),
        'seller_id':           StringType(),
        'product_category':     StringType(),
        'payment_type':         StringType(),
        'order_status':         StringType(),
        'customer_city':        StringType(),
        'customer_state':       StringType(),
    }

    for col_name, target_type in type_conversions.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, col(col_name).cast(target_type))

    logger.success(f"✅ Types convertis pour {len(type_conversions)} colonnes")
    return df


# ================================================================
# 4. CONVERSION DES DATES
# ================================================================

def convert_dates(df: DataFrame) -> DataFrame:
    """
    Normalise et enrichit les colonnes de dates.

    Transformations :
    1. String → Timestamp
    2. Extraction de composantes temporelles
    3. Calcul de métriques temporelles

    Args:
        df : DataFrame avec dates sous forme de String

    Returns:
        DataFrame avec dates converties et enrichies
    """
    logger.info("📅 Conversion et normalisation des dates...")

    # -------------------------------------------------------
    # Conversion de la date principale de commande
    # -------------------------------------------------------
    if 'order_purchase_timestamp' in df.columns:
        df = df.withColumn(
            'order_timestamp',
            to_timestamp(col('order_purchase_timestamp'), 'yyyy-MM-dd HH:mm:ss')
        ).withColumn(
            'order_date',
            to_date(col('order_timestamp'))
        )

        # Extraction des composantes temporelles
        df = df \
            .withColumn('order_year',    year(col('order_timestamp'))) \
            .withColumn('order_month',   month(col('order_timestamp'))) \
            .withColumn('order_quarter', quarter(col('order_timestamp'))) \
            .withColumn('order_week',    weekofyear(col('order_timestamp'))) \
            .withColumn('order_day',     dayofmonth(col('order_timestamp'))) \
            .withColumn('order_hour',    hour(col('order_timestamp'))) \
            .withColumn('order_dayofweek', dayofweek(col('order_timestamp'))) \
            .withColumn('order_month_name',
                        date_format(col('order_timestamp'), 'MMMM')) \
            .withColumn('order_year_month',
                        date_format(col('order_timestamp'), 'yyyy-MM'))

    # -------------------------------------------------------
    # Conversion de la date de livraison estimée
    # -------------------------------------------------------
    if 'estimated_delivery_date' in df.columns:
        df = df.withColumn(
            'estimated_delivery',
            to_date(col('estimated_delivery_date'), 'yyyy-MM-dd')
        )

        # Calcul du délai estimé de livraison en jours
        if 'order_date' in df.columns:
            df = df.withColumn(
                'estimated_delivery_days',
                datediff(
                    col('estimated_delivery'),
                    col('order_date')
                )
            )

    # -------------------------------------------------------
    # Classification temporelle (saison)
    # -------------------------------------------------------
    if 'order_month' in df.columns:
        df = df.withColumn(
            'order_season',
            when(col('order_month').isin([12, 1, 2]), 'Hiver')
            .when(col('order_month').isin([3, 4, 5]),  'Printemps')
            .when(col('order_month').isin([6, 7, 8]),  'Été')
            .otherwise('Automne')
        )

    # Classification horaire (moment de la journée)
    if 'order_hour' in df.columns:
        df = df.withColumn(
            'time_of_day',
            when(col('order_hour').between(6, 11),  'Matin')
            .when(col('order_hour').between(12, 17), 'Après-midi')
            .when(col('order_hour').between(18, 21), 'Soirée')
            .otherwise('Nuit')
        )

    logger.success("✅ Dates converties et enrichies")
    return df


# ================================================================
# 5. COLONNES CALCULÉES
# ================================================================

def add_computed_columns(df: DataFrame) -> DataFrame:
    """
    Ajoute des colonnes calculées (features métier).

    Ces colonnes dérivées sont très utiles pour :
    - Les analyses Spark SQL
    - Le Machine Learning (features)
    - La segmentation clients/produits

    Args:
        df : DataFrame Silver avec colonnes de base

    Returns:
        DataFrame enrichi avec nouvelles colonnes
    """
    logger.info("➕ Ajout des colonnes calculées...")

    # -------------------------------------------------------
    # MONTANTS FINANCIERS
    # -------------------------------------------------------
    # Recalcul du montant total (vérification)
    df = df.withColumn(
        'total_amount',
        spark_round(
            col('quantity').cast(DoubleType()) * col('price'),
            2
        )
    )

    # Montant total avec frais de livraison
    df = df.withColumn(
        'total_with_freight',
        spark_round(col('total_amount') + col('freight_value'), 2)
    )

    # Marge sur la livraison (freight / total)
    df = df.withColumn(
        'freight_ratio',
        spark_round(
            when(col('total_amount') > 0,
                 col('freight_value') / col('total_amount'))
            .otherwise(lit(0.0)),
            4
        )
    )

    # -------------------------------------------------------
    # INDICATEURS BINAIRES (pour le ML)
    # -------------------------------------------------------
    # Commande haute valeur (> 300€)
    df = df.withColumn(
        'is_high_value',
        (col('total_with_freight') > 300).cast(IntegerType())
    )

    # Commande avec paiement en plusieurs fois
    df = df.withColumn(
        'has_installments',
        (col('payment_installments') > 1).cast(IntegerType())
    )

    # Commande avec livraison rapide (< 7 jours)
    df = df.withColumn(
        'is_fast_delivery',
        (col('delivery_time') <= 7).cast(IntegerType())
    )

    # Client satisfait (note >= 4)
    df = df.withColumn(
        'is_satisfied',
        (col('review_score') >= 4.0).cast(IntegerType())
    )

    # -------------------------------------------------------
    # SEGMENTATION PAR VALEUR DE COMMANDE
    # -------------------------------------------------------
    df = df.withColumn(
        'order_value_category',
        when(col('total_with_freight') >= 1000, 'Premium')
        .when(col('total_with_freight') >= 300,  'Élevé')
        .when(col('total_with_freight') >= 100,  'Moyen')
        .otherwise('Bas')
    )

    # -------------------------------------------------------
    # SCORE DE LIVRAISON (1-5, plus rapide = meilleur)
    # -------------------------------------------------------
    df = df.withColumn(
        'delivery_score',
        when(col('delivery_time') <= 3,  lit(5))
        .when(col('delivery_time') <= 7,  lit(4))
        .when(col('delivery_time') <= 14, lit(3))
        .when(col('delivery_time') <= 21, lit(2))
        .otherwise(lit(1))
    )

    logger.success("✅ Colonnes calculées ajoutées")
    return df


# ================================================================
# 6. NORMALISATION DES CHAÎNES
# ================================================================

def normalize_strings(df: DataFrame) -> DataFrame:
    """
    Nettoie et normalise les colonnes de type texte.

    Problèmes corrigés :
    - Espaces superflus (leading/trailing whitespace)
    - Casse inconsistante (PARIS vs paris vs Paris)
    - Caractères spéciaux dans les catégories

    Args:
        df : DataFrame avec colonnes texte brutes

    Returns:
        DataFrame avec textes normalisés
    """
    logger.info("🔤 Normalisation des chaînes de caractères...")

    # Villes : Title Case (São Paulo → São Paulo)
    if 'customer_city' in df.columns:
        df = df.withColumn(
            'customer_city',
            trim(col('customer_city'))
        )

    # État : uppercase (sp → SP)
    if 'customer_state' in df.columns:
        df = df.withColumn(
            'customer_state',
            upper(trim(col('customer_state')))
        )

    # Catégorie : lowercase (BEAUTE → beaute)
    if 'product_category' in df.columns:
        df = df.withColumn(
            'product_category',
            lower(trim(col('product_category')))
        )

    # Type de paiement : lowercase
    if 'payment_type' in df.columns:
        df = df.withColumn(
            'payment_type',
            lower(trim(col('payment_type')))
        )

    # Statut commande : lowercase
    if 'order_status' in df.columns:
        df = df.withColumn(
            'order_status',
            lower(trim(col('order_status')))
        )

    logger.success("✅ Chaînes normalisées")
    return df


# ================================================================
# 7. VALIDATION DE LA QUALITÉ DES DONNÉES
# ================================================================

def validate_data(df: DataFrame, layer: str = "Silver") -> dict:
    """
    Calcule les métriques de qualité des données.

    Vérifie :
    - Complétude (% de valeurs non nulles)
    - Cohérence (prix > 0, quantity > 0, etc.)
    - Unicité (ordre_id unique)
    - Validité des plages (review_score entre 1 et 5)

    Args:
        df    : DataFrame à valider
        layer : Nom de la couche (pour les logs)

    Returns:
        Dictionnaire des métriques de qualité
    """
    logger.info(f"🔍 Validation de la qualité des données — Couche {layer}")

    total_rows = df.count()
    metrics = {
        'layer': layer,
        'total_rows': total_rows,
        'checks': {}
    }

    # -------------------------------------------------------
    # Vérifications de base
    # -------------------------------------------------------
    checks = {
        'prix_positif':     df.filter(col('price') > 0).count(),
        'qty_positive':     df.filter(col('quantity') > 0).count(),
        'order_id_unique':  df.select('order_id').distinct().count(),
        'review_valide':    df.filter(
            col('review_score').between(1.0, 5.0)
        ).count() if 'review_score' in df.columns else total_rows,
    }

    # Calcul des pourcentages
    for check_name, count_ok in checks.items():
        pct = 100 * count_ok / total_rows if total_rows > 0 else 0
        metrics['checks'][check_name] = {
            'count': count_ok,
            'percentage': round(pct, 2)
        }
        icon = "✅" if pct >= 99 else ("⚠️" if pct >= 95 else "❌")
        logger.info(f"   {icon} {check_name}: {count_ok:,}/{total_rows:,} ({pct:.1f}%)")

    # Rapport de qualité global
    avg_quality = sum(
        v['percentage'] for v in metrics['checks'].values()
    ) / len(metrics['checks'])

    metrics['overall_quality'] = round(avg_quality, 2)
    logger.info(f"\n   📊 Score qualité global : {avg_quality:.1f}%")

    return metrics


# ================================================================
# 8. PIPELINE COMPLET DE TRANSFORMATION
# ================================================================

def apply_silver_transformations(df: DataFrame) -> tuple:
    """
    Applique le pipeline complet de transformation Bronze → Silver.

    Ordre des transformations :
    1. Cast des types (avant tout)
    2. Normalisation des chaînes
    3. Suppression des doublons
    4. Nettoyage des nulls
    5. Conversion des dates
    6. Ajout des colonnes calculées
    7. Validation finale

    Args:
        df : DataFrame Bronze brut

    Returns:
        Tuple (DataFrame Silver, metrics dict)
    """
    logger.info("🚀 Pipeline de transformation Bronze → Silver")

    # Étape 1 : Cast
    df = cast_types(df)

    # Étape 2 : Normalisation
    df = normalize_strings(df)

    # Étape 3 : Déduplication
    df = remove_duplicates(df)

    # Étape 4 : Nulls
    df = clean_nulls(df)

    # Étape 5 : Dates
    df = convert_dates(df)

    # Étape 6 : Colonnes calculées
    df = add_computed_columns(df)

    # Étape 7 : Validation
    metrics = validate_data(df, "Silver")

    logger.success(f"✅ Pipeline Silver terminé — {metrics['total_rows']:,} lignes")

    return df, metrics
