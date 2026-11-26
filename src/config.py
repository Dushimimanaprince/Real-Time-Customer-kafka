import os

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"  
KAFKA_TOPIC = "heartbeats"                  
KAFKA_CONSUMER_GROUP = "db-writer"          


DB_CONFIG = {
    "host": "localhost",
    "port": 5433,  
    "dbname": "heartbeat_db",
    "user": "heartbeat_user",
    "password": "heartbeat_pass",
}

NUM_CUSTOMERS = 5
MIN_VALID_HEART_RATE = 30
MAX_VALID_HEART_RATE = 220
ANOMALY_PROBABILITY = 0.02
SEND_INTERVAL_SECONDS = 1

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5433")),
    "dbname": "heartbeat_db",
    "user": "heartbeat_user",
    "password": "heartbeat_pass",
}