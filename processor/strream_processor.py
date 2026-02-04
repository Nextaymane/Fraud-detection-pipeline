import os
import json
import time
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import redis
import psycopg2
from minio import Minio
import joblib

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'redpanda:9092')
REDIS_HOST = os.getenv('REDIS_HOST', 'redis')
REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))
POSTGRES_HOST = os.getenv('POSTGRES_HOST', 'postgres')
POSTGRES_DB = os.getenv('POSTGRES_DB', 'frauddb')
POSTGRES_USER = os.getenv('POSTGRES_USER', 'frauduser')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'fraudpass')
MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'minio:9000')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY', 'minioadmin123')

# Connexion Redis
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

# Connexion MinIO
minio_client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

# Schéma des transactions
transaction_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("merchant", StringType(), False),
    StructField("merchant_category", StringType(), False),
    StructField("country", StringType(), False),
    StructField("card_type", StringType(), False),
    StructField("timestamp", LongType(), False),
    StructField("ip_address", StringType(), False)
])

def create_spark_session():
    """Créer la session Spark avec configuration Kafka"""
    return SparkSession.builder \
        .appName("FraudDetectionProcessor") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.apache.kafka:kafka-clients:3.6.1") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.default.parallelism", "4") \
        .getOrCreate()

def enrich_with_redis(user_id):
    """Enrichir avec données Redis"""
    try:
        home_country = redis_client.get(f'user:{user_id}:country') or 'UNKNOWN'
        account_age = redis_client.get(f'user:{user_id}:account_age') or '0'
        avg_amount = redis_client.get(f'user:{user_id}:avg_amount') or '0'
        return home_country, int(account_age), float(avg_amount)
    except Exception as e:
        print(f"Redis enrichment error: {e}")
        return 'UNKNOWN', 0, 0.0

# UDF pour enrichissement Redis
enrich_udf = udf(enrich_with_redis, StructType([
    StructField("home_country", StringType()),
    StructField("account_age", IntegerType()),
    StructField("avg_amount", DoubleType())
]))

def calculate_fraud_score(amount, country, home_country, amount_last_5min, transactions_last_hour, avg_amount):
    """Calculer le score de fraude (simple règle métier)"""
    score = 0.0
    
    # Montant inhabituel (> 3x moyenne)
    if amount > avg_amount * 3:
        score += 0.3
    
    # Pays différent
    if country != home_country:
        score += 0.25
    
    # Dépenses élevées récentes
    if amount_last_5min > 1000:
        score += 0.2
    
    # Beaucoup de transactions récentes
    if transactions_last_hour > 10:
        score += 0.15
    
    # Montant très élevé
    if amount > 2000:
        score += 0.1
    
    return min(score, 1.0)

fraud_score_udf = udf(calculate_fraud_score, DoubleType())

def write_to_postgres(batch_df, batch_id):
    """Écrire les fraudes détectées dans PostgreSQL"""
    if batch_df.count() == 0:
        return
    
    try:
        # Connexion PostgreSQL
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )
        cursor = conn.cursor()
        
        # Insérer chaque ligne
        for row in batch_df.collect():
            cursor.execute("""
                INSERT INTO fraud_alerts (
                    transaction_id, user_id, amount, merchant, country,
                    user_home_country, transaction_timestamp, fraud_score,
                    is_fraud, amount_last_5min, transactions_last_hour, country_mismatch
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_id) DO NOTHING
            """, (
                row['transaction_id'],
                row['user_id'],
                row['amount'],
                row['merchant'],
                row['country'],
                row['home_country'],
                row['transaction_time'],
                row['fraud_score'],
                row['is_fraud'],
                row['amount_last_5min'],
                row['transactions_last_hour'],
                row['country_mismatch']
            ))
        
        conn.commit()
        cursor.close()
        conn.close()
        
        print(f"✅ Batch {batch_id}: Inserted {batch_df.count()} fraud alerts to PostgreSQL")
        
    except Exception as e:
        print(f"❌ PostgreSQL write error: {e}")

def main():
    print("=" * 60)
    print("🔍 FRAUD DETECTION - STREAM PROCESSOR")
    print("=" * 60)
    print(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Redis: {REDIS_HOST}:{REDIS_PORT}")
    print(f"PostgreSQL: {POSTGRES_HOST}/{POSTGRES_DB}")
    print("=" * 60)
    
    # Attendre que les services soient prêts
    print("Waiting for services...")
    time.sleep(20)
    
    # Créer Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print("Reading from Kafka...")
    
    # Lire le stream Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", "transactions") \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", "1000") \
        .load()
    
    # Parser JSON
    parsed_df = df.select(
        from_json(col("value").cast("string"), transaction_schema).alias("data")
    ).select("data.*")
    
    # Ajouter timestamp
    parsed_df = parsed_df.withColumn(
        "transaction_time",
        from_unixtime(col("timestamp") / 1000).cast("timestamp")
    )
    
    # Enrichissement Redis
    enriched_df = parsed_df.withColumn(
        "enriched",
        enrich_udf(col("user_id"))
    ).select(
        "*",
        col("enriched.home_country").alias("home_country"),
        col("enriched.account_age").alias("account_age"),
        col("enriched.avg_amount").alias("avg_amount")
    )
    
    # Détection pays différent
    enriched_df = enriched_df.withColumn(
        "country_mismatch",
        when(col("country") != col("home_country"), True).otherwise(False)
    )
    
    # Fenêtres glissantes (5 minutes)
    windowed_df = enriched_df.withWatermark("transaction_time", "10 minutes") \
        .groupBy(
            col("user_id"),
            window(col("transaction_time"), "5 minutes", "1 minute")
        ).agg(
            sum("amount").alias("amount_last_5min"),
            count("*").alias("transactions_last_5min")
        )
    
    # Fenêtre 1 heure
    hourly_window_df = enriched_df.withWatermark("transaction_time", "1 hour") \
        .groupBy(
            col("user_id"),
            window(col("transaction_time"), "1 hour", "10 minutes")
        ).agg(
            count("*").alias("transactions_last_hour")
        )
    
    # Joindre avec fenêtres
    result_df = enriched_df.alias("t") \
        .join(
            windowed_df.alias("w"),
            (col("t.user_id") == col("w.user_id")) &
            (col("t.transaction_time") >= col("w.window.start")) &
            (col("t.transaction_time") <= col("w.window.end")),
            "left"
        ).join(
            hourly_window_df.alias("h"),
            (col("t.user_id") == col("h.user_id")) &
            (col("t.transaction_time") >= col("h.window.start")) &
            (col("t.transaction_time") <= col("h.window.end")),
            "left"
        ).select(
            col("t.*"),
            coalesce(col("amount_last_5min"), lit(0.0)).alias("amount_last_5min"),
            coalesce(col("transactions_last_hour"), lit(0)).alias("transactions_last_hour")
        )
    
    # Calculer score de fraude
    scored_df = result_df.withColumn(
        "fraud_score",
        fraud_score_udf(
            col("amount"),
            col("country"),
            col("home_country"),
            col("amount_last_5min"),
            col("transactions_last_hour"),
            col("avg_amount")
        )
    )
    
    # Détecter fraude (score > 0.7)
    fraud_df = scored_df.withColumn(
        "is_fraud",
        when(col("fraud_score") > 0.7, True).otherwise(False)
    )
    
    # Filtrer uniquement les fraudes
    fraud_only_df = fraud_df.filter(col("is_fraud") == True)
    
    # Écrire dans PostgreSQL (uniquement fraudes)
    query_postgres = fraud_only_df.writeStream \
        .outputMode("append") \
        .foreachBatch(write_to_postgres) \
        .trigger(processingTime='10 seconds') \
        .start()
    
    # Écrire TOUTES les transactions dans MinIO (Parquet) - pour audit
    query_minio = fraud_df.writeStream \
        .format("parquet") \
        .option("path", "s3a://transactions-processed/") \
        .option("checkpointLocation", "/tmp/checkpoint-minio") \
        .option("fs.s3a.endpoint", f"http://{MINIO_ENDPOINT}") \
        .option("fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .option("fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .option("fs.s3a.path.style.access", "true") \
        .option("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .partitionBy("is_fraud") \
        .outputMode("append") \
        .trigger(processingTime='30 seconds') \
        .start()
    
    # Console output pour debug
    query_console = fraud_only_df.select(
        "transaction_id", "user_id", "amount", "country", 
        "home_country", "fraud_score", "is_fraud"
    ).writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", False) \
        .trigger(processingTime='10 seconds') \
        .start()
    
    print("✅ Stream processing started!")
    print("Waiting for data...")
    
    # Attendre les requêtes
    spark.streams.awaitAnyTermination()

if __name__ == '__main__':
    main()

    