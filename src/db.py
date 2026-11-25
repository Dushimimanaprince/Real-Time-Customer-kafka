import psycopg2

from src.config import DB_CONFIG

INSERT_QUERY = """
    INSERT INTO heartbeats (customer_id, timestamp, heart_rate)
    VALUES (%s, %s, %s)
    ON CONFLICT (customer_id, timestamp) DO NOTHING
"""


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def insert_reading(connection, reading):
    with connection.cursor() as cursor:
        cursor.execute(
            INSERT_QUERY,
            (reading["customer_id"], reading["timestamp"], reading["heart_rate"]),
        )
        inserted = cursor.rowcount
    connection.commit()
    return inserted


if __name__ == "__main__":
    sample = {
        "customer_id": 999,
        "timestamp": "2026-01-01T00:00:00+00:00",
        "heart_rate": 70,
    }
    connection = get_connection()
    print(insert_reading(connection, sample))
    print(insert_reading(connection, sample))
    with connection.cursor() as cursor:
        cursor.execute("DELETE FROM heartbeats WHERE customer_id = 999")
    connection.commit()
    connection.close()