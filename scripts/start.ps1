#!/usr/bin/env powershell
# ================================================================
# SMART RETAIL ANALYTICS — Script de démarrage Windows
# ================================================================
# Ce script lance l'intégralité de la plateforme Big Data.
#
# UTILISATION : .\scripts\start.ps1
# ================================================================

Write-Host ""
Write-Host "================================================================" -ForegroundColor Cyan
Write-Host "   SMART RETAIL ANALYTICS — Démarrage de la Plateforme" -ForegroundColor Cyan
Write-Host "================================================================" -ForegroundColor Cyan
Write-Host ""

# Vérification de Docker
Write-Host "[1/6] Vérification de Docker Desktop..." -ForegroundColor Yellow
$dockerVersion = docker --version 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Docker Desktop n'est pas installé ou n'est pas démarré !" -ForegroundColor Red
    Write-Host "   → Téléchargez Docker Desktop : https://www.docker.com/products/docker-desktop/" -ForegroundColor Red
    exit 1
}
Write-Host "✅ Docker : $dockerVersion" -ForegroundColor Green

# Vérification de Python
Write-Host "[2/6] Vérification de Python..." -ForegroundColor Yellow
$pythonVersion = python --version 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Python n'est pas installé !" -ForegroundColor Red
    exit 1
}
Write-Host "✅ Python : $pythonVersion" -ForegroundColor Green

# Génération du dataset si nécessaire
$datasetPath = "data\raw\ecommerce_data.csv"
Write-Host "[3/6] Vérification du dataset..." -ForegroundColor Yellow
if (-not (Test-Path $datasetPath)) {
    Write-Host "   → Dataset non trouvé. Génération en cours..." -ForegroundColor Yellow
    python scripts\generate_dataset.py
    if ($LASTEXITCODE -ne 0) {
        Write-Host "❌ Échec de la génération du dataset !" -ForegroundColor Red
        exit 1
    }
} else {
    $lines = (Get-Content $datasetPath | Measure-Object -Line).Lines
    Write-Host "✅ Dataset existant : $lines lignes" -ForegroundColor Green
}

# Démarrage des services Docker
Write-Host "[4/6] Démarrage des services Docker..." -ForegroundColor Yellow
Write-Host "   → Construction des images (première fois : ~5-10 min)..." -ForegroundColor Gray
docker-compose up -d --build

if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Échec du démarrage Docker !" -ForegroundColor Red
    Write-Host "   → Consultez les logs : docker-compose logs" -ForegroundColor Red
    exit 1
}

# Attente des services
Write-Host "[5/6] Attente du démarrage des services (60 secondes)..." -ForegroundColor Yellow
$services = @("zookeeper", "kafka", "minio", "postgres", "spark-master")
for ($i = 60; $i -gt 0; $i--) {
    Write-Host "   → $i secondes restantes..." -ForegroundColor Gray
    Start-Sleep -Seconds 5
    $i -= 4
}

# Vérification de l'état des services
Write-Host "[6/6] Vérification de l'état des services..." -ForegroundColor Yellow
docker-compose ps

Write-Host ""
Write-Host "================================================================" -ForegroundColor Green
Write-Host "   ✅ Smart Retail Analytics est DÉMARRÉ !" -ForegroundColor Green
Write-Host "================================================================" -ForegroundColor Green
Write-Host ""
Write-Host "   🌐 Accès aux interfaces :" -ForegroundColor Cyan
Write-Host "   ┌────────────────────────────────────────────────────┐" -ForegroundColor Cyan
Write-Host "   │  Kafka UI     : http://localhost:8080              │" -ForegroundColor White
Write-Host "   │  Spark Master : http://localhost:8081              │" -ForegroundColor White
Write-Host "   │  MinIO        : http://localhost:9001              │" -ForegroundColor White
Write-Host "   │               Login : minioadmin / minioadmin123   │" -ForegroundColor Gray
Write-Host "   │  Airflow      : http://localhost:8083              │" -ForegroundColor White
Write-Host "   │               Login : admin / admin                │" -ForegroundColor Gray
Write-Host "   └────────────────────────────────────────────────────┘" -ForegroundColor Cyan
Write-Host ""
Write-Host "   📋 Prochaines étapes :" -ForegroundColor Yellow
Write-Host "   1. Lancer le Producer Kafka :" -ForegroundColor White
Write-Host "      docker exec -it spark-master python /app/kafka/producer.py" -ForegroundColor Gray
Write-Host ""
Write-Host "   2. Lancer Spark Streaming :" -ForegroundColor White
Write-Host "      docker exec spark-master spark-submit /app/spark/streaming.py" -ForegroundColor Gray
Write-Host ""
Write-Host "   3. Ou utiliser Airflow (http://localhost:8083)" -ForegroundColor White
Write-Host "      pour lancer le DAG : ecommerce_pipeline" -ForegroundColor Gray
Write-Host ""
