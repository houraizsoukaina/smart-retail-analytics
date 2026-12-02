"""
================================================================
SMART RETAIL ANALYTICS — Test de Connexion Kafka
================================================================
RÔLE : Vérifier que Kafka est accessible et fonctionnel.
       À exécuter avant de lancer le Producer.

EXÉCUTION : python kafka/test_connection.py
================================================================
"""

import json
import sys
import os
import time

# Avoid shadowing the third-party kafka library
script_dir = os.path.dirname(os.path.abspath(__file__))
if script_dir in sys.path:
    sys.path.remove(script_dir)

from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient
from loguru import logger

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TEST_TOPIC = 'test-connection'

logger.remove()
logger.add(sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | {message}",
    colorize=True)


def test_connection():
    """Test de connexion complète à Kafka."""
    print()
    print("=" * 50)
    print("  TEST DE CONNEXION KAFKA")
    print(f"  Serveur : {KAFKA_BOOTSTRAP_SERVERS}")
    print("=" * 50)
    print()
    
    results = {}
    
    # -------------------------------------------------------
    # TEST 1 : Admin Client
    # -------------------------------------------------------
    logger.info("Test 1/3 : Connexion Admin Client...")
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id='test-admin',
            request_timeout_ms=5000
        )
        topics = admin.list_topics()
        admin.close()
        logger.success(f"✅ Admin Client OK — Topics : {list(topics)[:5]}")
        results['admin'] = True
    except Exception as e:
        logger.error(f"❌ Admin Client ÉCHEC : {e}")
        results['admin'] = False
    
    # -------------------------------------------------------
    # TEST 2 : Producer
    # -------------------------------------------------------
    logger.info("Test 2/3 : Producer (envoi message test)...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            request_timeout_ms=5000
        )
        
        future = producer.send(TEST_TOPIC, {'test': True, 'timestamp': time.time()})
        record = future.get(timeout=10)
        producer.close()
        
        logger.success(f"✅ Producer OK — Partition {record.partition}, Offset {record.offset}")
        results['producer'] = True
    except Exception as e:
        logger.error(f"❌ Producer ÉCHEC : {e}")
        results['producer'] = False
    
    # -------------------------------------------------------
    # TEST 3 : Topic ecommerce_orders
    # -------------------------------------------------------
    logger.info("Test 3/3 : Vérification topic ecommerce_orders...")
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id='test-admin2',
            request_timeout_ms=5000
        )
        topics = admin.list_topics()
        admin.close()
        
        if 'ecommerce_orders' in topics:
            logger.success("✅ Topic 'ecommerce_orders' existe !")
            results['topic'] = True
        else:
            logger.warning("⚠️  Topic 'ecommerce_orders' n'existe pas encore")
            logger.info("   → Créez-le : python kafka/topics.py")
            results['topic'] = False
    except Exception as e:
        logger.error(f"❌ Vérification topic ÉCHEC : {e}")
        results['topic'] = False
    
    # -------------------------------------------------------
    # RÉSUMÉ
    # -------------------------------------------------------
    print()
    print("=" * 50)
    passed = sum(results.values())
    total = len(results)
    
    if passed == total:
        logger.success(f"✅ SUCCÈS : {passed}/{total} tests passés")
        logger.info("   Kafka est prêt ! Lancez le Producer :")
        logger.info("   python kafka/producer.py")
    else:
        logger.error(f"❌ ÉCHEC : {passed}/{total} tests passés")
        logger.info("   Vérifiez que Kafka est démarré :")
        logger.info("   docker-compose up -d kafka")
    print("=" * 50)
    print()
    
    return passed == total


if __name__ == '__main__':
    success = test_connection()
    sys.exit(0 if success else 1)
