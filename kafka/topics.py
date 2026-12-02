"""
================================================================
SMART RETAIL ANALYTICS — Gestion des Topics Kafka
================================================================
RÔLE DE CE FICHIER :
    Ce script crée et configure les topics Kafka nécessaires
    au projet. Il doit être exécuté UNE FOIS avant de lancer
    le Producer.

TOPICS CRÉÉS :
    • ecommerce_orders   : Commandes clients en temps réel
    • ecommerce_dlq      : Dead Letter Queue (messages en erreur)

CONCEPTS KAFKA EXPLIQUÉS :
    • Topic     : Canal de communication (comme une file d'attente)
    • Partition : Division du topic pour le parallélisme
    • Réplication Factor : Copies pour la tolérance aux pannes
    • Offset    : Position d'un message dans une partition

EXÉCUTION :
    # Depuis l'hôte Windows :
    python kafka/topics.py

    # Ou depuis Docker :
    docker exec spark-master python /app/kafka/topics.py

ERREURS FRÉQUENTES :
    ❌ NoBrokersAvailable → Kafka n'est pas démarré
       Solution : docker-compose up -d kafka
    ❌ TopicAlreadyExistsException → Le topic existe déjà
       Solution : Normal, le script l'ignore automatiquement
================================================================
"""

import time
import sys
import os

# Avoid shadowing the third-party kafka library
script_dir = os.path.dirname(os.path.abspath(__file__))
if script_dir in sys.path:
    sys.path.remove(script_dir)

from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError, KafkaConnectionError
NoBrokersAvailable = KafkaConnectionError  # kafka-python 3.x compat
from loguru import logger

# ---------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------

# Adresse du broker Kafka
# - En dehors de Docker : localhost:9092
# - Dans un conteneur Docker : kafka:29092
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

# Définition des topics à créer
# Format : (nom, partitions, replication_factor, description)
TOPICS_CONFIG = [
    {
        'name': 'ecommerce_orders',
        'num_partitions': 3,        # 3 partitions = 3 consumers en parallèle
        'replication_factor': 1,    # 1 réplique (dev/test)
        'description': 'Commandes e-commerce en temps réel',
        'configs': {
            # Rétention des messages : 7 jours
            'retention.ms': str(7 * 24 * 60 * 60 * 1000),
            # Taille max d'un message : 10 MB
            'max.message.bytes': str(10 * 1024 * 1024),
            # Compression : lz4 pour performance
            'compression.type': 'lz4',
        }
    },
    {
        'name': 'ecommerce_dlq',    # Dead Letter Queue
        'num_partitions': 1,
        'replication_factor': 1,
        'description': 'Messages en erreur (Dead Letter Queue)',
        'configs': {
            'retention.ms': str(30 * 24 * 60 * 60 * 1000),  # 30 jours
        }
    }
]

# ---------------------------------------------------------------
# CONFIGURATION DU LOGGER
# ---------------------------------------------------------------
# loguru est plus lisible que le logging standard
logger.remove()  # Supprime le handler par défaut
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>KAFKA TOPICS</cyan> | {message}",
    colorize=True,
    level="INFO"
)


# ================================================================
# FONCTION PRINCIPALE
# ================================================================

def wait_for_kafka(bootstrap_servers: str, max_retries: int = 10) -> bool:
    """
    Attend que Kafka soit disponible.
    
    Kafka peut prendre 20-30 secondes à démarrer après Zookeeper.
    Cette fonction réessaie automatiquement.
    
    Args:
        bootstrap_servers: Adresse(s) du broker Kafka
        max_retries: Nombre maximum de tentatives
        
    Returns:
        True si Kafka est disponible, False sinon
    """
    logger.info(f"Connexion à Kafka : {bootstrap_servers}")
    
    for attempt in range(1, max_retries + 1):
        try:
            # Tentative de connexion
            client = KafkaAdminClient(
                bootstrap_servers=bootstrap_servers,
                client_id='smart-retail-admin',
                request_timeout_ms=5000
            )
            client.close()
            logger.success(f"✅ Kafka disponible ! (tentative {attempt}/{max_retries})")
            return True
            
        except (KafkaConnectionError, Exception) as e:
            logger.warning(f"⏳ Kafka pas encore disponible... ({attempt}/{max_retries}): {e}")
            time.sleep(5)  # Attendre 5 secondes avant de réessayer
    
    logger.error("❌ Impossible de se connecter à Kafka après {} tentatives", max_retries)
    return False


def create_topics(bootstrap_servers: str) -> dict:
    """
    Crée tous les topics définis dans TOPICS_CONFIG.
    
    Args:
        bootstrap_servers: Adresse(s) du broker Kafka
        
    Returns:
        Dictionnaire avec le statut de création de chaque topic
    """
    results = {}
    
    # Connexion au client Admin Kafka
    admin_client = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id='smart-retail-admin',
        request_timeout_ms=10000
    )
    
    try:
        # Récupérer les topics existants
        existing_topics = admin_client.list_topics()
        logger.info(f"Topics existants : {list(existing_topics)}")
        
        # Créer les objets NewTopic
        topics_to_create = []
        
        for config in TOPICS_CONFIG:
            topic_name = config['name']
            
            if topic_name in existing_topics:
                logger.warning(f"⚠️  Topic '{topic_name}' existe déjà → ignoré")
                results[topic_name] = 'already_exists'
            else:
                # Création de l'objet NewTopic avec configuration
                new_topic = NewTopic(
                    name=topic_name,
                    num_partitions=config['num_partitions'],
                    replication_factor=config['replication_factor'],
                    topic_configs=config.get('configs', {})
                )
                topics_to_create.append(new_topic)
                logger.info(f"📋 Topic à créer : '{topic_name}' "
                           f"({config['num_partitions']} partitions)")
        
        # Création des topics en une seule requête
        if topics_to_create:
            admin_client.create_topics(
                new_topics=topics_to_create,
                validate_only=False
            )
            
            for topic in topics_to_create:
                logger.success(f"✅ Topic créé : '{topic.name}'")
                results[topic.name] = 'created'
    
    except Exception as e:
        logger.error(f"Erreur lors de la création des topics : {e}")
        raise
    
    finally:
        admin_client.close()
    
    return results


def describe_topics(bootstrap_servers: str):
    """
    Affiche les détails des topics créés.
    
    Args:
        bootstrap_servers: Adresse(s) du broker Kafka
    """
    admin_client = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id='smart-retail-admin'
    )
    
    try:
        # Liste tous les topics (sans les topics internes __*)
        all_topics = [t for t in admin_client.list_topics() 
                      if not t.startswith('__')]
        
        if not all_topics:
            logger.warning("Aucun topic trouvé")
            return
        
        logger.info("=" * 50)
        logger.info("📊 RÉSUMÉ DES TOPICS KAFKA")
        logger.info("=" * 50)
        
        for topic_name in all_topics:
            logger.info(f"  📌 Topic : {topic_name}")
        
        logger.info("=" * 50)
    
    finally:
        admin_client.close()


def delete_topics(bootstrap_servers: str, topic_names: list):
    """
    Supprime des topics existants (utile pour reset).
    
    ATTENTION : Supprime toutes les données !
    
    Args:
        bootstrap_servers: Adresse(s) du broker Kafka
        topic_names: Liste des topics à supprimer
    """
    admin_client = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id='smart-retail-admin'
    )
    
    try:
        existing = admin_client.list_topics()
        to_delete = [t for t in topic_names if t in existing]
        
        if not to_delete:
            logger.warning("Aucun topic à supprimer")
            return
        
        admin_client.delete_topics(to_delete)
        logger.success(f"✅ Topics supprimés : {to_delete}")
    
    finally:
        admin_client.close()


# ================================================================
# POINT D'ENTRÉE
# ================================================================

def main():
    """
    Point d'entrée principal.
    Gère les arguments en ligne de commande.
    """
    print()
    print("=" * 60)
    print("  SMART RETAIL ANALYTICS — Gestion des Topics Kafka")
    print("=" * 60)
    print(f"  Broker : {KAFKA_BOOTSTRAP_SERVERS}")
    print("=" * 60)
    print()
    
    # Étape 1 : Attendre que Kafka soit disponible
    if not wait_for_kafka(KAFKA_BOOTSTRAP_SERVERS):
        logger.error("Abandonment : Kafka n'est pas disponible")
        sys.exit(1)
    
    # Vérifier si on doit reset (supprimer et recréer)
    if '--reset' in sys.argv:
        logger.warning("🔄 Mode RESET : suppression des topics existants...")
        delete_topics(
            KAFKA_BOOTSTRAP_SERVERS,
            [t['name'] for t in TOPICS_CONFIG]
        )
        time.sleep(2)  # Attendre la propagation
    
    # Étape 2 : Créer les topics
    logger.info("Création des topics...")
    results = create_topics(KAFKA_BOOTSTRAP_SERVERS)
    
    # Étape 3 : Afficher le résumé
    logger.info("Récupération des informations...")
    describe_topics(KAFKA_BOOTSTRAP_SERVERS)
    
    # Bilan
    created = sum(1 for v in results.values() if v == 'created')
    existing = sum(1 for v in results.values() if v == 'already_exists')
    
    print()
    print("=" * 60)
    print(f"  ✅ Topics créés    : {created}")
    print(f"  ℹ️  Déjà existants  : {existing}")
    print()
    print("  Prochaine étape : lancer le Producer")
    print("  → python kafka/producer.py")
    print("=" * 60)
    print()


if __name__ == '__main__':
    main()
