import sys
import time
from datetime import datetime, timezone

from src.config import KAFKA_TOPIC
from src.db import get_connection
from src.producer import create_producer

TEST_KEY = "pipeline-test"
FIRST_TEST_CUSTOMER_ID = 9001
SENTINEL_CUSTOMER_ID = 9999
TIMEOUT_SECONDS = 30


def now():
    return datetime.now(timezone.utc).isoformat()


def scenario(name, customer_id, expected_rows, copies=1, **fields):
    reading = {"customer_id": customer_id, "timestamp": now(), **fields}
    return {
        "name": name,
        "reading": reading,
        "copies": copies,
        "expected_rows": expected_rows,
    }


def build_scenarios():
    return [
        scenario("normal reading", 9001, 1, heart_rate=72),
        scenario("lower boundary (30)", 9002, 1, heart_rate=30),
        scenario("upper boundary (220)", 9003, 1, heart_rate=220),
        scenario("too low (29)", 9004, 0, heart_rate=29),
        scenario("too high (221)", 9005, 0, heart_rate=221),
        scenario("missing heart_rate field", 9006, 0),
        scenario("non-integer heart_rate", 9007, 0, heart_rate="fast"),
        scenario("duplicate message sent twice", 9008, 1, copies=2, heart_rate=80),
    ]


def clean(connection):
    with connection.cursor() as cursor:
        cursor.execute(
            "DELETE FROM heartbeats WHERE customer_id BETWEEN %s AND %s",
            (FIRST_TEST_CUSTOMER_ID, SENTINEL_CUSTOMER_ID),
        )


def send_scenarios(scenarios):
    producer = create_producer()
    for item in scenarios:
        for _ in range(item["copies"]):
            producer.send(KAFKA_TOPIC, key=TEST_KEY, value=item["reading"])
    sentinel = {
        "customer_id": SENTINEL_CUSTOMER_ID,
        "timestamp": now(),
        "heart_rate": 70,
    }
    producer.send(KAFKA_TOPIC, key=TEST_KEY, value=sentinel)
    producer.flush()
    producer.close()


def count_rows(connection, customer_id):
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT COUNT(*) FROM heartbeats WHERE customer_id = %s",
            (customer_id,),
        )
        return cursor.fetchone()[0]


def wait_for_sentinel(connection):
    deadline = time.time() + TIMEOUT_SECONDS
    while time.time() < deadline:
        if count_rows(connection, SENTINEL_CUSTOMER_ID) > 0:
            return True
        time.sleep(1)
    return False


def run():
    connection = get_connection()
    connection.autocommit = True
    clean(connection)

    scenarios = build_scenarios()
    send_scenarios(scenarios)
    print("Scenarios sent, waiting for the consumer...")

    if not wait_for_sentinel(connection):
        print("FAIL: the consumer did not process the messages. Is it running?")
        connection.close()
        sys.exit(1)

    failures = 0
    for item in scenarios:
        actual = count_rows(connection, item["reading"]["customer_id"])
        passed = actual == item["expected_rows"]
        failures += 0 if passed else 1
        print(
            f"[{'PASS' if passed else 'FAIL'}] {item['name']}: "
            f"expected {item['expected_rows']} row(s), found {actual}"
        )

    clean(connection)
    connection.close()
    print(f"{len(scenarios) - failures}/{len(scenarios)} scenarios passed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    run()