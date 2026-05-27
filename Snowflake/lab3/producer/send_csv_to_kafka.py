import csv
import json
import os
import re
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "sales-json")
DATA_DIR = Path(os.getenv("DATA_DIR", "/opt/data"))
MESSAGE_DELAY_SECONDS = float(os.getenv("MESSAGE_DELAY_SECONDS", "0.02"))


def natural_sort_key(path: Path):
    parts = re.split(r"(\d+)", path.name)
    return [int(part) if part.isdigit() else part.lower() for part in parts]


def normalize_row(row: dict[str, str], row_id: int) -> dict[str, object]:
    cleaned = {}
    for key, value in row.items():
        if value is None:
            cleaned[key] = None
        else:
            stripped = value.strip()
            cleaned[key] = stripped if stripped else None
    cleaned["row_id"] = row_id
    cleaned["batch_offset"] = ((row_id - 1) // 1000) * 1000
    return cleaned


def wait_for_kafka(max_attempts: int = 30, sleep_seconds: int = 3):
    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
            admin.close()
            return
        except Exception as error:  # pragma: no cover
            last_error = error
            print(f"Kafka is not ready yet (attempt {attempt}/{max_attempts}): {error}", flush=True)
            time.sleep(sleep_seconds)
    raise RuntimeError(f"Kafka did not become ready: {last_error}")


def ensure_topic():
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    try:
        admin.create_topics(
            new_topics=[
                NewTopic(
                    name=TOPIC,
                    num_partitions=1,
                    replication_factor=1,
                )
            ],
            validate_only=False,
        )
        print(f"Created topic {TOPIC}", flush=True)
    except TopicAlreadyExistsError:
        print(f"Topic {TOPIC} already exists", flush=True)
    finally:
        admin.close()


def iter_csv_files():
    files = sorted(DATA_DIR.glob("mock*.csv"), key=natural_sort_key)
    if not files:
        raise FileNotFoundError(f"No mock*.csv files found in {DATA_DIR}")
    return files


def produce_messages():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
    )

    sent = 0
    try:
        for csv_file in iter_csv_files():
            print(f"Streaming file {csv_file.name}", flush=True)
            with csv_file.open("r", encoding="utf-8", newline="") as handle:
                reader = csv.DictReader(handle)
                for row in reader:
                    sent += 1
                    producer.send(TOPIC, normalize_row(row, sent))
                    if MESSAGE_DELAY_SECONDS > 0:
                        time.sleep(MESSAGE_DELAY_SECONDS)
        producer.flush()
    finally:
        producer.close()

    print(f"Finished sending {sent} messages to Kafka topic {TOPIC}", flush=True)


if __name__ == "__main__":
    wait_for_kafka()
    ensure_topic()
    produce_messages()
