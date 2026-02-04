import os
import time
import json
import random
import uuid
from datetime import datetime, timedelta
from confluent_kafka import Producer
from confluent_kafka.avro import AvroProducer
from confluent_kafka.avro import load as avro_load
import redis
from faker import Faker

fake = Faker()

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'redpanda:9092')
SCHEMA_REGISTRY_URL = os.getenv('SCHEMA_REGISTRY_URL', 'http://redpanda:8081')
REDIS_HOST = os.getenv('REDIS_HOST', 'redis')
REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))
TPS = int(os.getenv('TRANSACTIONS_PER_SECOND', 100))  # Transactions per second

# Connexion Redis
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

# Charger le schéma Avro
value_schema = avro_load('/app/schemas/transaction.avsc')

# Configuration du producer Avro
producer_conf = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'schema.registry.url': SCHEMA_REGISTRY_URL,
    'client.id': 'transaction-producer',
    'compression.type': 'snappy',  # Compression pour réduire la bande passante
    'linger.ms': 10,  # Batching
    'batch.size': 16384,
}

producer = AvroProducer(producer_conf, default_value_schema=value_schema)

# Données de référence
MERCHANTS = {
    'retail': ['Amazon', 'Walmart', 'Target', 'Best Buy', 'Apple Store'],
    'restaurant': ['McDonald\'s', 'Starbucks', 'Chipotle', 'Subway', 'KFC'],
    'gas': ['Shell', 'Exxon', 'BP', 'Chevron', '7-Eleven'],
    'travel': ['Uber', 'Airbnb', 'Booking.com', 'Delta Airlines', 'Marriott'],
    'online': ['Netflix', 'Spotify', 'Amazon Prime', 'Disney+', 'HBO Max']
}

COUNTRIES = ['US', 'UK', 'FR', 'DE', 'CA', 'ES', 'IT', 'NL', 'BE', 'CH']
CARD_TYPES = ['VISA', 'MASTERCARD', 'AMEX', 'DISCOVER']
USER_IDS = [f'USER_{i:04d}' for i in range(1000, 2000)]  # 1000 utilisateurs

def init_redis_users():
    """Initialiser les données utilisateurs dans Redis"""
    print("Initializing user data in Redis...")
    for user_id in USER_IDS:
        if not redis_client.exists(f'user:{user_id}:country'):
            home_country = random.choice(COUNTRIES)
            redis_client.set(f'user:{user_id}:country', home_country)
            redis_client.set(f'user:{user_id}:account_age', random.randint(30, 3650))
            redis_client.set(f'user:{user_id}:avg_amount', round(random.uniform(50, 500), 2))
    print("User data initialized!")

def generate_transaction():
    """Générer une transaction aléatoire"""
    user_id = random.choice(USER_IDS)
    merchant_category = random.choice(list(MERCHANTS.keys()))
    merchant = random.choice(MERCHANTS[merchant_category])
    
    # 10% de chance de transaction frauduleuse
    is_suspicious = random.random() < 0.1
    
    if is_suspicious:
        # Transaction frauduleuse : montant élevé, pays différent
        amount = round(random.uniform(500, 5000), 2)
        user_country = redis_client.get(f'user:{user_id}:country')
        # Choisir un pays différent
        available_countries = [c for c in COUNTRIES if c != user_country]
        country = random.choice(available_countries) if available_countries else user_country
    else:
        # Transaction normale
        amount = round(random.uniform(5, 300), 2)
        # 90% dans le pays d'origine
        if random.random() < 0.9:
            country = redis_client.get(f'user:{user_id}:country')
        else:
            country = random.choice(COUNTRIES)
    
    transaction = {
        'transaction_id': str(uuid.uuid4()),
        'user_id': user_id,
        'amount': amount,
        'merchant': merchant,
        'merchant_category': merchant_category,
        'country': country,
        'card_type': random.choice(CARD_TYPES),
        'timestamp': int(datetime.now().timestamp() * 1000),
        'ip_address': fake.ipv4()
    }
    
    return transaction

def delivery_report(err, msg):
    """Callback pour confirmation d'envoi"""
    if err is not None:
        print(f'❌ Message delivery failed: {err}')
    # else:
    #     print(f'✅ Message delivered to {msg.topic()} [{msg.partition()}]')

def main():
    print("=" * 60)
    print("🚀 FRAUD DETECTION - TRANSACTION PRODUCER")
    print("=" * 60)
    print(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Schema Registry: {SCHEMA_REGISTRY_URL}")
    print(f"Target TPS: {TPS}")
    print("=" * 60)
    
    # Initialiser Redis
    init_redis_users()
    
    # Attendre que Kafka soit prêt
    print("Waiting for Kafka...")
    time.sleep(10)
    
    print("Starting transaction generation...")
    
    transaction_count = 0
    start_time = time.time()
    
    try:
        while True:
            # Générer et envoyer une transaction
            transaction = generate_transaction()
            
            producer.produce(
                topic='transactions',
                value=transaction,
                callback=delivery_report
            )
            
            transaction_count += 1
            
            # Afficher les stats toutes les 10 secondes
            if transaction_count % (TPS * 10) == 0:
                elapsed = time.time() - start_time
                actual_tps = transaction_count / elapsed
                print(f"📊 Sent {transaction_count} transactions | "
                      f"Actual TPS: {actual_tps:.2f} | "
                      f"Target: {TPS}")
            
            # Poll pour traiter les callbacks
            producer.poll(0)
            
            # Contrôle du débit
            time.sleep(1.0 / TPS)
            
    except KeyboardInterrupt:
        print("\n⏹️ Stopping producer...")
    finally:
        print(f"📤 Flushing remaining {len(producer)} messages...")
        producer.flush()
        print("✅ Producer stopped successfully!")

if __name__ == '__main__':
    main()