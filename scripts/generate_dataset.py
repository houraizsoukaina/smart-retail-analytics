"""
================================================================
SMART RETAIL ANALYTICS — Générateur de Dataset E-Commerce
================================================================
Ce script génère un dataset réaliste inspiré du dataset Olist
(Brazilian E-Commerce) avec 100 000+ commandes.

RÔLE : Créer des données synthétiques cohérentes pour simuler
       un vrai dataset e-commerce de production.

EXÉCUTION : python scripts/generate_dataset.py
================================================================
"""

import pandas as pd
import numpy as np
import random
import os
import sys
from datetime import datetime, timedelta
from faker import Faker
from tqdm import tqdm

# ---------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------
fake = Faker('pt_BR')  # Locale brésilienne pour réalisme
random.seed(42)
np.random.seed(42)

# Nombre de commandes à générer
N_ORDERS = 100_000

# Chemin de sortie
OUTPUT_PATH = os.path.join(os.path.dirname(__file__), '..', 'data', 'raw', 'ecommerce_data.csv')

# ---------------------------------------------------------------
# DONNÉES DE RÉFÉRENCE (inspirées du dataset Olist)
# ---------------------------------------------------------------

PRODUCT_CATEGORIES = {
    'beleza_saude': ('Beauté & Santé', 35.0, 150.0),
    'informatica_acessorios': ('Informatique & Accessoires', 80.0, 500.0),
    'automotivo': ('Automobile', 50.0, 300.0),
    'cama_mesa_banho': ('Maison & Bain', 40.0, 200.0),
    'moveis_decoracao': ('Meubles & Décoration', 100.0, 800.0),
    'esporte_lazer': ('Sport & Loisirs', 30.0, 250.0),
    'perfumaria': ('Parfumerie', 25.0, 120.0),
    'utilidades_domesticas': ('Ustensiles Ménagers', 20.0, 180.0),
    'telefonia': ('Téléphonie', 100.0, 1200.0),
    'ferramentas_jardim': ('Jardinage & Outils', 40.0, 350.0),
    'cool_stuff': ('Gadgets & Cadeaux', 15.0, 200.0),
    'relogios_presentes': ('Montres & Bijoux', 50.0, 500.0),
    'brinquedos': ('Jouets', 20.0, 150.0),
    'eletronicos': ('Électronique', 150.0, 2000.0),
    'livros_interesse_geral': ('Livres', 15.0, 80.0),
    'eletrodomesticos': ('Électroménager', 200.0, 1500.0),
    'alimentos_bebidas': ('Alimentation & Boissons', 10.0, 100.0),
    'construcao_ferramentas': ('Construction & Outils', 80.0, 600.0),
    'fashion_bolsas_e_acessorios': ('Mode & Sacs', 30.0, 300.0),
    'pet_shop': ('Animalerie', 20.0, 200.0),
}

CITIES = [
    ('São Paulo', 'SP', -23.5505, -46.6333),
    ('Rio de Janeiro', 'RJ', -22.9068, -43.1729),
    ('Belo Horizonte', 'MG', -19.9167, -43.9345),
    ('Brasília', 'DF', -15.7801, -47.9292),
    ('Curitiba', 'PR', -25.4284, -49.2733),
    ('Manaus', 'AM', -3.1190, -60.0217),
    ('Fortaleza', 'CE', -3.7172, -38.5432),
    ('Salvador', 'BA', -12.9714, -38.5014),
    ('Recife', 'PE', -8.0476, -34.8770),
    ('Porto Alegre', 'RS', -30.0346, -51.2177),
    ('Goiânia', 'GO', -16.6869, -49.2648),
    ('Belém', 'PA', -1.4558, -48.5044),
    ('Florianópolis', 'SC', -27.5954, -48.5480),
    ('Maceió', 'AL', -9.6498, -35.7089),
    ('Natal', 'RN', -5.7945, -35.2110),
    ('Teresina', 'PI', -5.0919, -42.8034),
    ('Campo Grande', 'MS', -20.4697, -54.6201),
    ('João Pessoa', 'PB', -7.1195, -34.8450),
    ('Aracaju', 'SE', -10.9472, -37.0731),
    ('Cuiabá', 'MT', -15.6010, -56.0974),
]

PAYMENT_TYPES = ['credit_card', 'boleto', 'voucher', 'debit_card']
PAYMENT_WEIGHTS = [0.74, 0.19, 0.04, 0.03]

ORDER_STATUSES = ['delivered', 'shipped', 'processing', 'canceled', 'invoiced']
STATUS_WEIGHTS = [0.97, 0.01, 0.01, 0.01, 0.00]

# ---------------------------------------------------------------
# GÉNÉRATEURS
# ---------------------------------------------------------------

def generate_order_id(i: int) -> str:
    """Génère un ID de commande unique."""
    return f"ORD-{str(i).zfill(8)}"

def generate_customer_id(i: int) -> str:
    """Génère un ID client (certains clients ont plusieurs commandes)."""
    customer_pool = int(N_ORDERS * 0.7)  # 70% du nombre de commandes = clients uniques
    customer_num = random.randint(1, customer_pool)
    return f"CUST-{str(customer_num).zfill(6)}"

def generate_seller_id() -> str:
    """Génère un ID vendeur."""
    return f"SELL-{str(random.randint(1, 3095)).zfill(4)}"

def generate_dates(start_date: datetime) -> tuple:
    """Génère des dates cohérentes de commande et livraison."""
    # Date de commande entre 2017 et 2023
    days_offset = random.randint(0, 365 * 6)
    order_date = start_date + timedelta(days=days_offset)
    
    # Ajout d'une heure réaliste (heures de pointe e-commerce)
    hour = np.random.choice(range(24), p=[
        0.005, 0.005, 0.005, 0.005, 0.005, 0.005,  # 0-5h  (0.03)
        0.02,  0.03,  0.04,  0.05,  0.06,  0.07,   # 6-11h (0.27)
        0.08,  0.08,  0.07,  0.07,  0.06,  0.07,   # 12-17h(0.43)
        0.07,  0.06,  0.05,  0.04,  0.03,  0.02    # 18-23h(0.27)
    ])
    order_date = order_date.replace(hour=hour, minute=random.randint(0, 59))
    
    # Délai de livraison entre 3 et 30 jours
    delivery_days = random.randint(3, 30)
    estimated_delivery = order_date + timedelta(days=delivery_days + random.randint(0, 5))
    
    return order_date, delivery_days, estimated_delivery

# ---------------------------------------------------------------
# GÉNÉRATION PRINCIPALE
# ---------------------------------------------------------------

def generate_dataset(n_orders: int) -> pd.DataFrame:
    """
    Génère le dataset complet e-commerce.
    
    Args:
        n_orders: Nombre de commandes à générer
        
    Returns:
        DataFrame pandas avec toutes les colonnes
    """
    print(f"\n{'='*60}")
    print(f"  SMART RETAIL ANALYTICS — Génération du Dataset")
    print(f"{'='*60}")
    print(f"  Nombre de commandes : {n_orders:,}")
    print(f"  Fichier de sortie   : {OUTPUT_PATH}")
    print(f"{'='*60}\n")
    
    start_date = datetime(2017, 1, 1)
    records = []
    
    categories = list(PRODUCT_CATEGORIES.keys())
    category_weights = [1/len(categories)] * len(categories)
    
    for i in tqdm(range(1, n_orders + 1), desc="Génération des commandes", unit="cmd"):
        
        # --- SÉLECTION CATÉGORIE ---
        cat_key = random.choices(categories, weights=category_weights)[0]
        cat_display, price_min, price_max = PRODUCT_CATEGORIES[cat_key]
        
        # --- SÉLECTION VILLE ---
        city_data = random.choices(CITIES, weights=[
            20, 15, 8, 7, 6, 5, 5, 5, 4, 4,
            3, 3, 3, 2, 2, 2, 2, 2, 1, 1
        ])[0]
        city, state, lat, lon = city_data
        
        # --- PRIX ET QUANTITÉ ---
        price = round(random.uniform(price_min, price_max), 2)
        quantity = random.choices([1, 2, 3, 4, 5], weights=[0.60, 0.20, 0.10, 0.07, 0.03])[0]
        freight_value = round(random.uniform(5, 50) + (price * 0.03), 2)
        
        # --- PAIEMENT ---
        payment_type = random.choices(PAYMENT_TYPES, weights=PAYMENT_WEIGHTS)[0]
        payment_value = round(price * quantity + freight_value, 2)
        
        if payment_type == 'credit_card':
            installments = random.choices([1, 2, 3, 6, 10, 12], weights=[0.30, 0.15, 0.15, 0.20, 0.15, 0.05])[0]
        else:
            installments = 1
        
        # --- DATES ---
        order_date, delivery_days, estimated_delivery = generate_dates(start_date)
        
        # --- STATUT ---
        status = random.choices(ORDER_STATUSES, weights=STATUS_WEIGHTS)[0]
        
        # --- REVIEW ---
        review_score = random.choices([1, 2, 3, 4, 5], weights=[0.05, 0.05, 0.10, 0.25, 0.55])[0]
        
        # --- PRODUIT ---
        product_name = f"{cat_display} - Produit {random.randint(1000, 9999)}"
        
        records.append({
            'order_id': generate_order_id(i),
            'customer_id': generate_customer_id(i),
            'customer_city': city,
            'customer_state': state,
            'customer_lat': lat,
            'customer_lon': lon,
            'product_category': cat_key,
            'product_category_display': cat_display,
            'product_name': product_name,
            'quantity': quantity,
            'price': price,
            'freight_value': freight_value,
            'payment_type': payment_type,
            'payment_installments': installments,
            'payment_value': payment_value,
            'order_status': status,
            'seller_id': generate_seller_id(),
            'review_score': review_score,
            'delivery_time': delivery_days,
            'order_purchase_timestamp': order_date.strftime('%Y-%m-%d %H:%M:%S'),
            'estimated_delivery_date': estimated_delivery.strftime('%Y-%m-%d'),
            'order_year': order_date.year,
            'order_month': order_date.month,
            'order_week': order_date.isocalendar()[1],
            'order_day_of_week': order_date.strftime('%A'),
        })
    
    df = pd.DataFrame(records)
    
    # ---------------------------------------------------------------
    # INTRODUCTION DE QUELQUES ANOMALIES (réalisme)
    # ---------------------------------------------------------------
    n_nulls = int(n_orders * 0.002)  # 0.2% de valeurs manquantes
    null_indices = random.sample(range(n_orders), n_nulls)
    df.loc[null_indices[:n_nulls//2], 'review_score'] = np.nan
    df.loc[null_indices[n_nulls//2:], 'delivery_time'] = np.nan
    
    # Quelques doublons (0.1%)
    n_dups = int(n_orders * 0.001)
    dup_indices = random.sample(range(n_orders), n_dups)
    df = pd.concat([df, df.iloc[dup_indices]], ignore_index=True)
    
    print(f"\n✅ Dataset généré avec succès !")
    print(f"   • Lignes totales    : {len(df):,}")
    print(f"   • Colonnes          : {len(df.columns)}")
    print(f"   • Valeurs nulles    : {df.isnull().sum().sum():,}")
    print(f"   • Doublons          : {df.duplicated().sum():,}")
    print(f"   • Période           : {df['order_purchase_timestamp'].min()} → {df['order_purchase_timestamp'].max()}")
    
    return df


def main():
    """Point d'entrée principal."""
    # Création du répertoire de sortie
    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
    
    # Génération du dataset
    df = generate_dataset(N_ORDERS)
    
    # Sauvegarde en CSV
    print(f"\n💾 Sauvegarde en cours...")
    df.to_csv(OUTPUT_PATH, index=False, encoding='utf-8')
    
    file_size = os.path.getsize(OUTPUT_PATH) / (1024 * 1024)
    print(f"✅ Fichier sauvegardé : {OUTPUT_PATH}")
    print(f"   Taille : {file_size:.1f} MB")
    
    # Aperçu des données
    print(f"\n📊 Aperçu des données :")
    print(df.head(3).to_string())
    
    print(f"\n📈 Statistiques :")
    print(f"   • CA Total simulé   : {(df['payment_value'].sum()):,.2f} €")
    print(f"   • Prix moyen        : {df['price'].mean():.2f} €")
    print(f"   • Score avis moyen  : {df['review_score'].mean():.2f}/5")
    print(f"\n{'='*60}")
    print(f"  Dataset prêt pour le pipeline Big Data !")
    print(f"{'='*60}\n")


if __name__ == '__main__':
    main()
