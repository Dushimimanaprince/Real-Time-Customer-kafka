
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