# 📊 SMART RETAIL ANALYTICS — Guide Power BI

Ce guide explique comment construire le dashboard professionnel final à partir des données traitées par Spark (Couche Gold).

---

## Étape 1 : Connexion aux Données

Dans ce projet, Spark sauvegarde les résultats finaux dans le dossier :
`data/gold_csv/` (à la racine du projet)

1. Ouvrez **Power BI Desktop**.
2. Cliquez sur **Obtenir les données** > **Texte/CSV**.
3. Naviguez vers le dossier `data/gold_csv/` et importez un par un les fichiers :
   - `gold_kpis_global`
   - `gold_sales_by_category`
   - `gold_sales_by_city`
   - `gold_top_customers`
   - `gold_payment_stats`
   - `ml_predictions` (pour la page Machine Learning)
4. Cliquez sur **Transformer les données** (Power Query).
5. Vérifiez que les types sont corrects (les prix en Nombre décimal, les quantités en Nombre entier).
6. Cliquez sur **Fermer et appliquer**.

---

## Étape 2 : Création de la Table Calendrier

Pour utiliser les fonctions de "Time Intelligence" (comparaison d'un mois sur l'autre) :

1. Allez dans l'onglet **Modélisation**.
2. Cliquez sur **Nouvelle table**.
3. Collez la formule suivante :
   ```dax
   Calendar = 
   ADDCOLUMNS(
       CALENDAR(DATE(2017,1,1), DATE(2023,12,31)),
       "Year", YEAR([Date]),
       "Month Number", MONTH([Date]),
       "Month Name", FORMAT([Date], "MMMM"),
       "Quarter", "Q" & FORMAT([Date], "Q"),
       "Year-Month", FORMAT([Date], "YYYY-MM")
   )
   ```
4. Dans la vue **Modèle** (sur la gauche), reliez la colonne `Date` de votre calendrier aux dates de vos autres tables.

---

## Étape 3 : Création des Mesures (DAX)

Les mesures DAX permettent de calculer dynamiquement les KPIs (qui s'adaptent quand on clique sur un filtre).

1. Ouvrez le fichier `dax_measures.txt` fourni dans ce dossier.
2. Dans Power BI, faites un clic droit sur la table `gold_kpis_global`.
3. Choisissez **Nouvelle mesure**.
4. Copiez/collez les formules une par une. 

*Les principales :*
- `Total Revenue`
- `Total Orders`
- `Average Basket`
- `Revenue Growth MoM %`

---

## Étape 4 : Construction des Pages (Design)

Le dashboard doit comporter 4 pages professionnelles.

### 🎨 Thème visuel recommandé
- **Fond** : Gris très clair (#F3F4F6) ou Sombre (#1F2937) pour un look Premium.
- **Couleur principale** : Bleu nuit (#1E3A8A) ou Violet (#6D28D9).
- Ajoutez des ombres légères sous vos graphiques pour un effet "Carte".

### Page 1 : Vue Exécutive (Executive Summary)
C'est la page que le PDG va regarder.
- **En haut (Cartes KPI)** : Total Revenue, Total Orders, Total Customers, Average Basket.
- **Graphique en courbes** : Évolution du CA par mois (Axe X : `Year-Month`, Axe Y : `Total Revenue`).
- **Graphique en anneau (Donut)** : Ventes par type de paiement (`payment_type`).
- **Treemap** : Top 10 des catégories qui rapportent le plus.
- **Filtres (Slicers)** : Année/Mois, Catégorie, Ville.

### Page 2 : Analyse Clients (Customer Insights)
- **Carte (Map)** : Répartition géographique du CA (`customer_city` ou `customer_state`).
- **Tableau** : Top 20 des clients (Nom, Nombre de commandes, CA total).
- **Graphique en barres empilées** : CA par État et par Catégorie de commande (Premium/Élevé/Moyen/Bas).

### Page 3 : Analyse Produits & Logistique
- **Graphique en barres horizontales** : Top 15 des catégories (`category` vs `items_sold`).
- **Nuage de points (Scatter plot)** : Prix moyen (X) vs Note moyenne (Y).
- **Jauge (Gauge)** : Délai de livraison moyen vs Objectif (ex: 7 jours).

### Page 4 : Machine Learning (Prédictions)
Cette page prouve l'efficacité de votre modèle Spark MLlib.
- **Nuage de points** : Valeur réelle (Axe X) vs Valeur Prédite (Axe Y). *Plus les points forment une ligne droite diagonale, meilleur est le modèle.*
- **Cartes KPI** : MAE (Erreur absolue moyenne), RMSE, R².
- **Graphique en cascade (Waterfall)** ou **Histogramme** : Distribution des erreurs de prédiction.

---

## 💡 Astuces pour la soutenance

1. **L'interactivité est reine** : Montrez au jury que lorsque vous cliquez sur la ville "São Paulo", TOUT le dashboard se met à jour en temps réel (le CA, les graphiques, les tops produits).
2. **Design** : Ne laissez pas les titres par défaut (ex: "Somme de total_with_freight par customer_city"). Renommez-les ("Chiffre d'Affaires par Ville").
3. **Machine Learning** : Expliquez bien la Page 4. C'est ce qui distingue ce projet d'un simple projet de visualisation. Vous avez utilisé l'IA (Random Forest) pour anticiper les revenus.
