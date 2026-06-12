import json
import uuid
from datetime import datetime, timezone
from confluent_kafka import Consumer, KafkaException, KafkaError
from .db import get_collections, ensure_indexes
from .config import KAFKA_BOOTSTRAP_SERVERS, load_config

def consume_observations(topic, group_id=None):
    cols = get_collections()
    collection = cols["observations"]

    if group_id is None:
        group_id = f"birdpipeline-{uuid.uuid4()}"

    print(f"Consuming from topic '{topic}' (group: {group_id})...")

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True
    })

    consumer.subscribe([topic])

    inserted = 0
    empty_polls = 0
    max_empty_polls = 3

    try:
        while True:
            msg = consumer.poll(timeout=2.0)

            if msg is None:
                empty_polls += 1
                if empty_polls >= max_empty_polls:
                    print("No more messages — stopping.")
                    break
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print("Reached end of partition.")
                    break
                else:
                    raise KafkaException(msg.error())

            empty_polls = 0
            obs = json.loads(msg.value().decode("utf-8"))
            obs["_ingested_at"] = datetime.now(timezone.utc).isoformat()
            collection.insert_one(obs)
            inserted += 1
            print(f"  Stored: {obs.get('species_name', 'unknown')} | fields: {list(obs.keys())}")

    finally:
        consumer.close()

    print(f"\nInserted {inserted} observations.")

def main():
    config = load_config()
    topic = config["kafka_topic"]
    ensure_indexes()
    consume_observations(topic, group_id=f"birdpipeline-{uuid.uuid4()}")

if __name__ == "__main__":
    main()