import json

from kafka import KafkaConsumer

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_TOPIC,
    MAX_VALID_HEART_RATE,
    MIN_VALID_HEART_RATE,
)
from src.db import get_connection, insert_reading

REQUIRED_FIELDS = ("customer_id", "timestamp", "heart_rate")


def create_consumer():
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )


def is_valid(reading):
    if not all(field in reading for field in REQUIRED_FIELDS):
        return False
    heart_rate = reading["heart_rate"]
    return (
        isinstance(heart_rate, int)
        and MIN_VALID_HEART_RATE <= heart_rate <= MAX_VALID_HEART_RATE
    )


def run():
    consumer = create_consumer()
    connection = get_connection()
    try:
        for message in consumer:
            reading = message.value
            if is_valid(reading):
                inserted = insert_reading(connection, reading)
                status = "stored" if inserted else "duplicate skipped"
            else:
                status = "REJECTED"
            print(
                f"partition={message.partition} offset={message.offset} "
                f"customer={reading.get('customer_id')} "
                f"hr={reading.get('heart_rate')} -> {status}"
            )
            consumer.commit()
    except KeyboardInterrupt:
        print("Stopping consumer")
    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    run()