import json
import time

from kafka import KafkaProducer

from src.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, SEND_INTERVAL_SECONDS
from src.data_generator import generate_batch


def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        key_serializer=lambda key: str(key).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


def run():
    producer = create_producer()
    try:
        while True:
            for reading in generate_batch():
                future = producer.send(
                    KAFKA_TOPIC, key=reading["customer_id"], value=reading
                )
                metadata = future.get(timeout=10)
                print(
                    f"customer={reading['customer_id']} "
                    f"hr={reading['heart_rate']} "
                    f"-> partition={metadata.partition} offset={metadata.offset}"
                )
            time.sleep(SEND_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("Stopping producer")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    run()