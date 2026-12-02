#!/usr/bin/env powershell
# ================================================================
# SMART RETAIL ANALYTICS — Script d'arrêt
# ================================================================
Write-Host ""
Write-Host "================================================================" -ForegroundColor Red
Write-Host "   SMART RETAIL ANALYTICS — Arrêt de la Plateforme" -ForegroundColor Red
Write-Host "================================================================" -ForegroundColor Red
Write-Host ""

Write-Host "Arrêt de tous les services..." -ForegroundColor Yellow
docker-compose down

Write-Host ""
Write-Host "Voulez-vous supprimer les volumes (données) ? [o/N]" -ForegroundColor Yellow
$response = Read-Host
if ($response -eq "o" -or $response -eq "O") {
    docker-compose down -v
    Write-Host "✅ Volumes supprimés" -ForegroundColor Green
}

Write-Host "✅ Tous les services sont arrêtés." -ForegroundColor Green
