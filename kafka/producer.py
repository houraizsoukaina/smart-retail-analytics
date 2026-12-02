"""
================================================================
SMART RETAIL ANALYTICS — Kafka Producer Python
================================================================
RÔLE DE CE FICHIER :
    Ce script simule l'ingestion de données e-commerce en
    temps réel. Il :
        1. Lit le fichier CSV ligne par ligne
        2. Transforme chaque ligne en message JSON
        3. Envoie chaque message dans Kafka
        4. Attend 1 seconde entre chaque envoi (simulation)
        5. Affiche les statistiques en temps réel

FONCTIONNEMENT :
    CSV → JSON → Kafka Topic (ecommerce_orders)

UTILISATION :
    # Mode standard (1 message / seconde)
    python kafka/producer.py

    # Mode rapide (pour les démos / tests) : 100 msg/sec
    python kafka/producer.py --fast

    # Nombre limité de messages
    python kafka/producer.py --max 500

    # Depuis Docker
    docker exec spark-master python /app/kafka/producer.py

ERREURS FRÉQUENTES :
    ❌ NoBrokersAvailable    → Kafka non démarré
       Solution : docker-compose up -d kafka

    ❌ FileNotFoundError     → Dataset non généré
       Solution : python scripts/generate_dataset.py

    ❌ KafkaTimeoutError     → Timeout réseau
       Solution : Augmenter request_timeout_ms

    ❌ MessageSizeTooLarge   → Message trop grand
       Solution : Vérifier max.message.bytes dans topics.py
================================================================
"""

import json
import time
import csv
import os
import sys
import argparse
import signal
from datetime import datetime

# Avoid shadowing the third-party kafka library
script_dir = os.path.dirname(os.path.abspath(__file__))
if script_dir in sys.path:
    sys.path.remove(script_dir)

from kafka import KafkaProducer
from kafka.errors import KafkaConnectionError, KafkaTimeoutError
NoBrokersAvailable = KafkaConnectionError  # kafka-python 3.x compat
from loguru import logger
from tqdm import tqdm

# ---------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------

# Adresses Kafka
# - Windows (hôte) : localhost:9092
# - Conteneur Docker : kafka:29092
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

# Nom du topic Kafka de destination
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'ecommerce_orders')

# Chemin vers le dataset CSV
DATA_PATH = os.getenv(
    'DATA_PATH',
    os.path.join(os.path.dirname(__file__), '..', 'data', 'raw', 'ecommerce_data.csv')
)

# Délai entre les messages (secondes)
DEFAULT_DELAY = 1.0

# Compteurs globaux (pour le signal handler)
stats = {
    'sent': 0,
    'errors': 0,
    'start_time': None
}

# Flag pour arrêt propre
running = True


# ---------------------------------------------------------------
# CONFIGURATION DU LOGGER
# ---------------------------------------------------------------
logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>PRODUCER</cyan> | {message}",
    colorize=True,
    level="INFO"
)


# ================================================================
# GESTIONNAIRE DE SIGNAL (Ctrl+C)
# ================================================================

def signal_handler(sig, frame):
    """
    Gestion propre de l'interruption Ctrl+C.
    Affiche les statistiques finales avant de quitter.
    """
    global running
    running = False
    
    elapsed = time.time() - stats['start_time'] if stats['start_time'] else 0
    rate = stats['sent'] / elapsed if elapsed > 0 else 0
    
    print()
    logger.info("=" * 55)
    logger.info("🛑 Arrêt du Producer (Ctrl+C)")
    logger.info(f"   Messages envoyés : {stats['sent']:,}")
    logger.info(f"   Erreurs          : {stats['errors']}")
    logger.info(f"   Durée            : {elapsed:.1f}s")
    logger.info(f"   Débit moyen      : {rate:.2f} msg/s")
    logger.info("=" * 55)
    sys.exit(0)


signal.signal(signal.SIGINT, signal_handler)


# ================================================================
# SÉRIALISEUR JSON
# ================================================================

def json_serializer(data: dict) -> bytes:
    """
    Convertit un dictionnaire Python en bytes JSON.
    
    Kafka travaille avec des bytes, pas des strings.
    Cette fonction est utilisée par le Producer pour
    sérialiser chaque message automatiquement.
    
    Args:
        data: Dictionnaire Python représentant une commande
        
    Returns:
        Bytes encodés en UTF-8
    """
    return json.dumps(data, ensure_ascii=False, default=str).encode('utf-8')


def key_serializer(key: str) -> bytes:
    """
    Sérialise la clé du message.
    
    La clé détermine la partition Kafka :
    - Même clé → même partition (garantit l'ordre)
    - Clé None → partition round-robin
    
    Args:
        key: Clé du message (order_id)
        
    Returns:
        Bytes de la clé
    """
    return key.encode('utf-8') if key else None


# ================================================================
# CRÉATION DU PRODUCER KAFKA
# ================================================================

def create_producer(bootstrap_servers: str, max_retries: int = 10) -> KafkaProducer:
    """
    Crée et retourne un Producer Kafka configuré.
    
    Configuration du Producer :
    - acks='all'        : Attendre la confirmation de tous les replicas
    - retries=3         : 3 tentatives en cas d'échec
    - compression       : gzip pour réduire la bande passante
    - batch_size        : Regrouper plusieurs messages (performance)
    - linger_ms         : Attendre 10ms pour remplir le batch
    
    Args:
        bootstrap_servers: Adresse(s) du broker Kafka
        max_retries: Nombre de tentatives de connexion
        
    Returns:
        Instance KafkaProducer configurée
    """
    for attempt in range(1, max_retries + 1):
        try:
            logger.info(f"Connexion à Kafka ({attempt}/{max_retries})...")
            
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                
                # Sérialiseurs
                value_serializer=json_serializer,
                key_serializer=key_serializer,
                
                # Fiabilité
                # 'all' = attendre l'accusé de réception de tous les replicas
                acks='all',
                retries=3,
                retry_backoff_ms=1000,
                
                # Performance
                # Regrouper jusqu'à 16 KB avant d'envoyer
                batch_size=16384,
                # Attendre max 10ms pour remplir un batch
                linger_ms=10,
                # Buffer total : 32 MB
                buffer_memory=33554432,
                
                # Compression gzip des messages
                compression_type='gzip',
                
                # Timeouts
                request_timeout_ms=30000,      # 30 secondes
                max_block_ms=60000,            # 60 secondes max de blocage
                
                # ID du client (visible dans Kafka UI)
                client_id='smart-retail-producer-v1',
            )
            
            logger.success(f"✅ Connecté à Kafka : {bootstrap_servers}")
            return producer
        
        except (KafkaConnectionError, Exception) as e:
            if 'could not' in str(e).lower() or 'connection' in str(e).lower() or 'broker' in str(e).lower() or attempt == max_retries:
                if attempt < max_retries:
                    logger.warning(f"⏳ Kafka pas disponible... nouvelle tentative dans 5s ({e})")
                    time.sleep(5)
                else:
                    logger.error("❌ Impossible de se connecter à Kafka !")
                    logger.error("   Vérifiez que Kafka est démarré : docker-compose up -d kafka")
                    sys.exit(1)
            else:
                raise


# ================================================================
# LECTURE ET PRÉPARATION DES DONNÉES
# ================================================================

def load_csv_data(file_path: str) -> list:
    """
    Charge les données du fichier CSV en mémoire.
    
    Chaque ligne CSV est transformée en dictionnaire Python.
    Le CSV est entièrement lu au démarrage pour :
    - Compter le nombre total de lignes (barre de progression)
    - Permettre les lectures répétées (mode boucle)
    
    Args:
        file_path: Chemin absolu vers le fichier CSV
        
    Returns:
        Liste de dictionnaires (une commande par dict)
    """
    file_path = os.path.abspath(file_path)
    
    if not os.path.exists(file_path):
        logger.error(f"❌ Dataset introuvable : {file_path}")
        logger.error("   Générez le dataset d'abord : python scripts/generate_dataset.py")
        sys.exit(1)
    
    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    logger.info(f"📂 Chargement du dataset : {file_path}")
    logger.info(f"   Taille : {file_size_mb:.1f} MB")
    
    records = []
    with open(file_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            records.append(dict(row))
    
    logger.success(f"✅ Dataset chargé : {len(records):,} commandes")
    return records


# ================================================================
# ENRICHISSEMENT DU MESSAGE
# ================================================================

def enrich_message(record: dict) -> dict:
    """
    Enrichit le message avec des métadonnées avant envoi.
    
    Ajoute :
    - timestamp_ingestion : Moment exact de l'envoi
    - source              : Identifier la source du message
    - pipeline_version    : Version du pipeline
    - total_amount        : Montant calculé (qty × price)
    
    Args:
        record: Dictionnaire CSV brut
        
    Returns:
        Dictionnaire enrichi avec métadonnées
    """
    # Copie du record pour ne pas modifier l'original
    message = dict(record)
    
    # -------------------------------------------------------
    # CALCUL DU MONTANT TOTAL
    # -------------------------------------------------------
    try:
        # total_amount = quantité × prix unitaire
        quantity = float(message.get('quantity', 1))
        price = float(message.get('price', 0))
        freight = float(message.get('freight_value', 0))
        
        message['total_amount'] = round(quantity * price, 2)
        message['total_with_freight'] = round(quantity * price + freight, 2)
    except (ValueError, TypeError):
        message['total_amount'] = 0.0
        message['total_with_freight'] = 0.0
    
    # -------------------------------------------------------
    # MÉTADONNÉES D'INGESTION
    # -------------------------------------------------------
    message['_metadata'] = {
        'timestamp_ingestion': datetime.utcnow().isoformat() + 'Z',
        'source': 'kafka-producer',
        'pipeline_version': '1.0.0',
        'topic': KAFKA_TOPIC,
    }
    
    return message


# ================================================================
# CALLBACKS KAFKA
# ================================================================

def on_send_success(record_metadata):
    """
    Callback appelé quand un message est envoyé avec succès.
    
    record_metadata contient :
    - topic     : Nom du topic
    - partition : Numéro de partition (0, 1 ou 2)
    - offset    : Position du message dans la partition
    """
    stats['sent'] += 1
    # On n'affiche pas ici pour ne pas surcharger la console
    # L'affichage est géré dans la boucle principale


def on_send_error(excp):
    """
    Callback appelé quand un message échoue.
    
    Permet de ne pas bloquer le Producer en cas d'erreur.
    """
    stats['errors'] += 1
    logger.error(f"❌ Erreur d'envoi : {excp}")


# ================================================================
# BOUCLE PRINCIPALE D'ENVOI
# ================================================================

def send_messages(
    producer: KafkaProducer,
    records: list,
    topic: str,
    delay: float = 1.0,
    max_messages: int = None,
    loop: bool = False
):
    """
    Boucle principale qui envoie les messages vers Kafka.
    
    Fonctionnement :
    1. Parcourt la liste des commandes
    2. Enrichit chaque commande avec des métadonnées
    3. Utilise l'order_id comme clé (garantit l'ordre par commande)
    4. Envoie de manière asynchrone (callbacks)
    5. Affiche les stats toutes les 10 commandes
    
    Args:
        producer    : Instance KafkaProducer
        records     : Liste des commandes à envoyer
        topic       : Nom du topic Kafka
        delay       : Délai en secondes entre messages
        max_messages: Nombre max de messages à envoyer
        loop        : Répéter infiniment si True
    """
    global running
    
    stats['start_time'] = time.time()
    iteration = 0
    
    logger.info("=" * 55)
    logger.info(f"🚀 DÉMARRAGE DU PRODUCER KAFKA")
    logger.info(f"   Topic       : {topic}")
    logger.info(f"   Débit       : 1 message / {delay}s")
    logger.info(f"   Commandes   : {len(records):,}")
    logger.info(f"   Mode boucle : {'OUI' if loop else 'NON'}")
    logger.info("   Appuyez sur Ctrl+C pour arrêter proprement")
    logger.info("=" * 55)
    print()
    
    while running:
        # Créer la barre de progression
        total = max_messages or len(records)
        pbar = tqdm(
            records[:total],
            desc="📨 Envoi Kafka",
            unit="msg",
            colour="green",
            bar_format="{l_bar}{bar}| {n_fmt}/{total_fmt} [{elapsed}<{remaining}, {rate_fmt}]"
        )
        
        for record in pbar:
            if not running:
                break
            if max_messages and stats['sent'] >= max_messages:
                running = False
                break
            
            # -----------------------------------------------
            # ENRICHISSEMENT DU MESSAGE
            # -----------------------------------------------
            message = enrich_message(record)
            
            # -----------------------------------------------
            # CLÉ DU MESSAGE
            # La clé détermine la partition :
            # Messages avec même order_id → même partition
            # -----------------------------------------------
            message_key = message.get('order_id', f'key-{stats["sent"]}')
            
            # -----------------------------------------------
            # ENVOI ASYNCHRONE
            # Le Producer envoie et appelle les callbacks
            # -----------------------------------------------
            try:
                producer.send(
                    topic=topic,
                    key=message_key,
                    value=message
                ).add_callback(on_send_success).add_errback(on_send_error)
                
                # Affichage périodique (toutes les 10 commandes)
                if stats['sent'] % 10 == 0 and stats['sent'] > 0:
                    elapsed = time.time() - stats['start_time']
                    rate = stats['sent'] / elapsed
                    
                    pbar.set_postfix({
                        'envoyés': f"{stats['sent']:,}",
                        'erreurs': stats['errors'],
                        'débit': f"{rate:.1f}/s",
                    })
                
                # Affichage détaillé toutes les 50 commandes
                if stats['sent'] % 50 == 0 and stats['sent'] > 0:
                    logger.info(
                        f"📦 [{stats['sent']:>6}] "
                        f"order={message.get('order_id', 'N/A')[:15]} | "
                        f"city={message.get('customer_city', 'N/A'):<15} | "
                        f"cat={message.get('product_category', 'N/A'):<25} | "
                        f"total={message.get('total_with_freight', 0):>8.2f}€"
                    )
            
            except KafkaTimeoutError as e:
                stats['errors'] += 1
                logger.error(f"Timeout Kafka : {e}")
            
            except Exception as e:
                stats['errors'] += 1
                logger.error(f"Erreur envoi : {e}")
            
            # -----------------------------------------------
            # TEMPORISATION
            # -----------------------------------------------
            time.sleep(delay)
        
        # -------------------------------------------------------
        # FIN D'UN CYCLE
        # -------------------------------------------------------
        iteration += 1
        elapsed = time.time() - stats['start_time']
        rate = stats['sent'] / elapsed if elapsed > 0 else 0
        
        logger.info(f"\n{'='*55}")
        logger.info(f"✅ Cycle {iteration} terminé")
        logger.info(f"   Messages envoyés : {stats['sent']:,}")
        logger.info(f"   Erreurs          : {stats['errors']}")
        logger.info(f"   Débit moyen      : {rate:.2f} msg/s")
        logger.info(f"{'='*55}")
        
        # Flush pour s'assurer que tous les messages sont envoyés
        producer.flush(timeout=30)
        
        if not loop:
            running = False
            break
        
        logger.info(f"🔄 Redémarrage du cycle (mode boucle)...")
        time.sleep(2)


# ================================================================
# POINT D'ENTRÉE
# ================================================================

def parse_arguments():
    """Parse les arguments de la ligne de commande."""
    parser = argparse.ArgumentParser(
        description='Smart Retail Analytics — Kafka Producer',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples :
  python kafka/producer.py                    # Standard (1 msg/s)
  python kafka/producer.py --fast             # Rapide (100 msg/s)
  python kafka/producer.py --delay 0.5        # 2 msg/s
  python kafka/producer.py --max 100          # 100 messages seulement
  python kafka/producer.py --loop             # Boucle infinie
  python kafka/producer.py --fast --max 1000  # 1000 msg rapides
        """
    )
    
    parser.add_argument(
        '--delay', type=float, default=DEFAULT_DELAY,
        help=f'Délai entre messages en secondes (défaut: {DEFAULT_DELAY})'
    )
    parser.add_argument(
        '--fast', action='store_true',
        help='Mode rapide : 100 messages/seconde (delay=0.01)'
    )
    parser.add_argument(
        '--max', type=int, default=None,
        help='Nombre maximum de messages à envoyer'
    )
    parser.add_argument(
        '--loop', action='store_true',
        help='Répéter indéfiniment les données (simulation continue)'
    )
    parser.add_argument(
        '--topic', type=str, default=KAFKA_TOPIC,
        help=f'Nom du topic Kafka (défaut: {KAFKA_TOPIC})'
    )
    parser.add_argument(
        '--servers', type=str, default=KAFKA_BOOTSTRAP_SERVERS,
        help=f'Adresse(s) du broker Kafka (défaut: {KAFKA_BOOTSTRAP_SERVERS})'
    )
    
    return parser.parse_args()


def main():
    """Point d'entrée principal du Producer."""
    
    # -------------------------------------------------------
    # AFFICHAGE DU BANNER
    # -------------------------------------------------------
    print()
    print("=" * 60)
    print("  🛒 SMART RETAIL ANALYTICS — Kafka Producer")
    print("=" * 60)
    print(f"  Kafka   : {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"  Topic   : {KAFKA_TOPIC}")
    print(f"  Dataset : {DATA_PATH}")
    print("=" * 60)
    print()
    
    # -------------------------------------------------------
    # PARSING DES ARGUMENTS
    # -------------------------------------------------------
    args = parse_arguments()
    
    # Mode rapide
    delay = 0.01 if args.fast else args.delay
    
    if args.fast:
        logger.warning("⚡ Mode RAPIDE activé : ~100 messages/seconde")
    
    # -------------------------------------------------------
    # CHARGEMENT DES DONNÉES
    # -------------------------------------------------------
    records = load_csv_data(DATA_PATH)
    
    # -------------------------------------------------------
    # CRÉATION DU PRODUCER
    # -------------------------------------------------------
    producer = create_producer(args.servers)
    
    # -------------------------------------------------------
    # ENVOI DES MESSAGES
    # -------------------------------------------------------
    try:
        send_messages(
            producer=producer,
            records=records,
            topic=args.topic,
            delay=delay,
            max_messages=args.max,
            loop=args.loop
        )
    
    finally:
        # Toujours fermer le producer proprement
        logger.info("Fermeture du Producer...")
        producer.flush(timeout=30)
        producer.close(timeout=10)
        
        # Statistiques finales
        elapsed = time.time() - (stats['start_time'] or time.time())
        rate = stats['sent'] / elapsed if elapsed > 0 else 0
        
        print()
        print("=" * 60)
        print("  📊 STATISTIQUES FINALES")
        print("=" * 60)
        print(f"  Messages envoyés   : {stats['sent']:,}")
        print(f"  Erreurs            : {stats['errors']}")
        print(f"  Durée totale       : {elapsed:.1f}s")
        print(f"  Débit moyen        : {rate:.2f} msg/s")
        print("=" * 60)
        
        if stats['sent'] > 0:
            print()
            print("  ✅ Producer terminé avec succès !")
            print("  → Prochaine étape : lancer Spark Streaming")
            print("    docker exec spark-master spark-submit /app/spark/streaming.py")
        print()


if __name__ == '__main__':
    main()
