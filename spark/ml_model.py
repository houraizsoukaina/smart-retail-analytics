"""
================================================================
SMART RETAIL ANALYTICS — Machine Learning (Spark MLlib)
================================================================
RÔLE DE CE FICHIER :
    Entraîne un modèle de Machine Learning pour prédire la
    valeur totale d'une commande (total_with_freight) en
    fonction de ses caractéristiques (features).

    Utilise l'API DataFrame de Spark MLlib qui est conçue
    pour scaler sur des pétaoctets de données.

PIPELINE ML SPARK :
    1. StringIndexer   : Convertit les textes (ex: villes) en nombres
    2. OneHotEncoder   : Crée des variables binaires (dummy variables)
    3. VectorAssembler : Regroupe toutes les features en un seul vecteur
    4. StandardScaler  : Normalise l'échelle des données
    5. RandomForest    : Entraîne l'algorithme d'arbre de décision
    
    (Ces étapes sont regroupées dans un objet Pipeline)

ÉVALUATION :
    • RMSE (Root Mean Square Error) : Erreur moyenne en euros
    • R2 (R-squared)                : % de variance expliquée
    • MAE (Mean Absolute Error)     : Erreur absolue moyenne

EXÉCUTION :
    docker exec spark-master spark-submit /app/spark/ml_model.py

    # Mode local :
    spark-submit spark/ml_model.py --local
================================================================
"""

import os
import sys
import argparse
from datetime import datetime
from loguru import logger

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, round as spark_round, abs as spark_abs

# Imports Spark MLlib
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
)
from pyspark.ml.regression import (
    RandomForestRegressor, LinearRegression, DecisionTreeRegressor
)
from pyspark.ml.evaluation import RegressionEvaluator

# Imports depuis le projet
sys.path.insert(0, os.path.dirname(__file__))
from spark_utils import (
    create_spark_session,
    ensure_buckets,
    SILVER_PATH, GOLD_PATH, ML_MODEL_PATH
)

# ---------------------------------------------------------------
# LOGGER
# ---------------------------------------------------------------
logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>MACHINE_LEARNING</cyan> | {message}",
    colorize=True,
    level="INFO"
)


# ================================================================
# PRÉPARATION DES DONNÉES
# ================================================================

def prepare_data(spark: SparkSession, local_mode: bool = False) -> DataFrame:
    """
    Charge les données Silver et sélectionne les features pour le ML.
    """
    if local_mode:
        path = "/app/data/silver/orders_cleaned.parquet"
        if not os.path.exists(path):
             logger.error(f"Fichier local non trouvé : {path}")
             raise FileNotFoundError(path)
        logger.info(f"📂 Lecture locale : {path}")
        df = spark.read.parquet(path)
    else:
        logger.info(f"📡 Lecture MinIO Silver : {SILVER_PATH}")
        df = spark.read.format("parquet").load(SILVER_PATH)

    # Filtrer les valeurs nulles sur la cible et les features
    features_cols = [
        'quantity', 'freight_value', 'payment_installments', 
        'review_score', 'delivery_time',
        'customer_state', 'product_category', 'payment_type'
    ]
    target_col = 'total_with_freight'

    initial_count = df.count()
    
    # Nettoyage des nulls pour le ML
    df = df.dropna(subset=features_cols + [target_col])
    
    # On limite les catégories aberrantes pour éviter une explosion de la dimensionnalité
    # (Par exemple, si on avait des milliers de villes, on prendrait plutôt l'état)
    
    final_count = df.count()
    logger.info(f"   Lignes valides pour le ML : {final_count:,} (supprimées: {initial_count - final_count:,})")
    
    return df


# ================================================================
# CRÉATION DU PIPELINE ML
# ================================================================

def build_ml_pipeline(algo: str = 'rf') -> tuple:
    """
    Construit le pipeline de prétraitement et le modèle.
    
    Un Pipeline Spark garantit que les mêmes transformations
    (StringIndexer, Scaler, etc.) seront appliquées exactement 
    de la même façon sur les données de test ou sur de nouvelles
    données en production.
    """
    logger.info(f"⚙️  Construction du Pipeline ML (Algo : {algo.upper()})...")
    
    stages = []

    # 1. Variables Catégorielles
    # ---------------------------
    cat_cols = ['customer_state', 'product_category', 'payment_type']
    
    # StringIndexer : 'SP' -> 0.0, 'RJ' -> 1.0, etc.
    indexers = [
        StringIndexer(inputCol=c, outputCol=f"{c}_index", handleInvalid="keep")
        for c in cat_cols
    ]
    stages.extend(indexers)

    # OneHotEncoder : 0.0 -> [1, 0, 0], 1.0 -> [0, 1, 0]
    # Indispensable pour éviter que le modèle croie que 'RJ' (1) est supérieur à 'SP' (0)
    encoders = [
        OneHotEncoder(inputCol=f"{c}_index", outputCol=f"{c}_ohe")
        for c in cat_cols
    ]
    stages.extend(encoders)

    # 2. Variables Numériques
    # ---------------------------
    num_cols = ['quantity', 'freight_value', 'payment_installments', 'review_score', 'delivery_time']

    # 3. Assemblage du Vecteur de Features
    # ---------------------------
    # Spark ML exige que TOUTES les features soient dans une seule colonne de type Vector
    assembler_inputs = [f"{c}_ohe" for c in cat_cols] + num_cols
    assembler = VectorAssembler(inputCols=assembler_inputs, outputCol="raw_features")
    stages.append(assembler)

    # 4. Standardisation
    # ---------------------------
    # Met toutes les variables sur la même échelle (moyenne=0, ecart-type=1)
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=False)
    stages.append(scaler)

    # 5. Modèle (Estimateur)
    # ---------------------------
    target_col = "total_with_freight"
    
    if algo == 'rf':
        model = RandomForestRegressor(
            featuresCol="features", 
            labelCol=target_col,
            numTrees=20,          # Nombre d'arbres
            maxDepth=5,           # Profondeur max (éviter l'overfitting)
            seed=42
        )
    elif algo == 'lr':
        model = LinearRegression(
            featuresCol="features", 
            labelCol=target_col,
            maxIter=10, 
            regParam=0.3, 
            elasticNetParam=0.8
        )
    elif algo == 'dt':
        model = DecisionTreeRegressor(
            featuresCol="features", 
            labelCol=target_col,
            maxDepth=5,
            seed=42
        )
    else:
        raise ValueError(f"Algorithme inconnu : {algo}")
        
    stages.append(model)
    
    # 6. Création du Pipeline
    # ---------------------------
    pipeline = Pipeline(stages=stages)
    
    return pipeline, target_col


# ================================================================
# ÉVALUATION
# ================================================================

def evaluate_predictions(predictions: DataFrame, target_col: str) -> dict:
    """Calcule RMSE, MAE et R2."""
    
    # Root Mean Square Error (Erreur moyenne au carré)
    evaluator_rmse = RegressionEvaluator(
        labelCol=target_col, predictionCol="prediction", metricName="rmse"
    )
    rmse = evaluator_rmse.evaluate(predictions)
    
    # Mean Absolute Error (Erreur absolue moyenne)
    evaluator_mae = RegressionEvaluator(
        labelCol=target_col, predictionCol="prediction", metricName="mae"
    )
    mae = evaluator_mae.evaluate(predictions)
    
    # R-squared (Variance expliquée)
    evaluator_r2 = RegressionEvaluator(
        labelCol=target_col, predictionCol="prediction", metricName="r2"
    )
    r2 = evaluator_r2.evaluate(predictions)
    
    return {
        'RMSE': round(rmse, 2),
        'MAE': round(mae, 2),
        'R2': round(r2, 4)
    }


# ================================================================
# SAUVEGARDE
# ================================================================

def save_ml_results(predictions: DataFrame, local_mode: bool = False):
    """Sauvegarde les prédictions en couche Gold."""
    
    # On ajoute l'erreur absolue pour l'analyse dans Power BI
    pred_to_save = predictions.select(
        "order_id", "customer_state", "product_category", "quantity", 
        "price", "freight_value", "total_with_freight", 
        spark_round("prediction", 2).alias("predicted_total")
    )
    
    pred_to_save = pred_to_save.withColumn(
        "absolute_error", 
        spark_round(spark_abs(col("total_with_freight") - col("predicted_total")), 2)
    )

    if local_mode:
        path = "/app/data/gold/ml_predictions"
        csv_path = "/app/data/gold_csv/ml_predictions"
    else:
        path = f"{GOLD_PATH}ml_predictions/"
        csv_path = "/app/data/gold/ml_predictions_csv"
        
    logger.info(f"💾 Sauvegarde des prédictions (Gold) → {path}")
    
    # Parquet
    pred_to_save.coalesce(1).write.format("parquet").mode("overwrite").save(path)
    
    # CSV (pour Power BI via dossier monté)
    pred_to_save.coalesce(1).write.format("csv").mode("overwrite").option("header", "true").save(csv_path)


# ================================================================
# ENTRAÎNEMENT
# ================================================================

def run_ml_pipeline(spark: SparkSession, algo: str = 'rf', local_mode: bool = False):
    """Exécute tout le processus Machine Learning."""
    start_time = datetime.now()
    
    logger.info("=" * 55)
    logger.info(f"🧠 PIPELINE MACHINE LEARNING ({algo.upper()})")
    logger.info("=" * 55)
    
    # 1. Données
    df = prepare_data(spark, local_mode)
    
    # 2. Train / Test Split (80% / 20%)
    logger.info("✂️  Séparation Train (80%) / Test (20%)...")
    train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)
    logger.info(f"   Train : {train_df.count():,} | Test : {test_df.count():,}")
    
    # 3. Construction Pipeline
    pipeline, target_col = build_ml_pipeline(algo)
    
    # 4. Entraînement
    logger.info(f"⏳ Entraînement du modèle (cela peut prendre quelques minutes)...")
    model = pipeline.fit(train_df)
    logger.success("✅ Entraînement terminé !")
    
    # 5. Prédictions sur Test
    logger.info("🔮 Génération des prédictions sur les données de Test...")
    predictions = model.transform(test_df)
    
    # 6. Évaluation
    metrics = evaluate_predictions(predictions, target_col)
    
    # 7. Sauvegarde
    save_ml_results(predictions, local_mode)
    
    # Optionnel : Sauvegarder le modèle sérialisé
    # model_path = f"{ML_MODEL_PATH}{algo}_model"
    # model.write().overwrite().save(model_path)
    
    # -------------------------------------------------------
    # RAPPORT FINAL
    # -------------------------------------------------------
    duration = (datetime.now() - start_time).total_seconds()
    
    print()
    logger.info("=" * 55)
    logger.info("📊 RAPPORT MACHINE LEARNING")
    logger.info(f"   Algorithme      : {algo.upper()}")
    logger.info(f"   Durée totale    : {duration:.1f}s")
    logger.info(f"   RMSE (Erreur)   : {metrics['RMSE']} € (plus c'est bas, mieux c'est)")
    logger.info(f"   MAE (Absolu)    : {metrics['MAE']} €")
    logger.info(f"   R² (Précision)  : {metrics['R2'] * 100:.2f} % (proche de 100% = excellent)")
    logger.info("=" * 55)


# ================================================================
# POINT D'ENTRÉE
# ================================================================

def parse_arguments():
    parser = argparse.ArgumentParser(description="Smart Retail Analytics — Machine Learning")
    parser.add_argument('--local', action='store_true', help='Mode local (fichiers locaux)')
    parser.add_argument('--algo', type=str, default='rf', choices=['rf', 'lr', 'dt'], 
                        help='Algorithme: rf (RandomForest), lr (LinearReg), dt (DecisionTree)')
    return parser.parse_args()


def main():
    print()
    print("=" * 60)
    print("  🧠 SMART RETAIL ANALYTICS — Spark MLlib")
    print("  Prédiction de la valeur des commandes")
    print("=" * 60)
    print()

    args = parse_arguments()
    ensure_buckets(['gold'])

    spark = create_spark_session(
        app_name="SmartRetailAnalytics-ML",
        master=os.getenv('SPARK_MASTER_URL', 'spark://spark-master:7077')
    )

    try:
        run_ml_pipeline(spark, args.algo, args.local)
        
        print()
        print("=" * 60)
        print("  ✅ Pipeline ML terminé avec succès !")
        print("  Prochaine étape → Orchestration avec Airflow")
        print("=" * 60)
        print()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
