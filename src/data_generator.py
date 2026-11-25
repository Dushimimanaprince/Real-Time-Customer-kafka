import random
from datetime import datetime, timezone

from src.config import (
    ANOMALY_PROBABILITY,
    MAX_VALID_HEART_RATE,
    MIN_VALID_HEART_RATE,
    NUM_CUSTOMERS,
)

BASELINES = {
    customer_id: random.randint(60, 85)
    for customer_id in range(1, NUM_CUSTOMERS + 1)
}


def generate_reading(customer_id):
    if random.random() < ANOMALY_PROBABILITY:
        heart_rate = random.choice(
            [
                random.randint(0, MIN_VALID_HEART_RATE - 1),
                random.randint(MAX_VALID_HEART_RATE + 1, 300),
            ]
        )
    else:
        heart_rate = int(random.gauss(BASELINES[customer_id], 5))

    return {
        "customer_id": customer_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "heart_rate": heart_rate,
    }


def generate_batch():
    return [generate_reading(customer_id) for customer_id in BASELINES]


if __name__ == "__main__":
    for reading in generate_batch():
        print(reading)