import json
from confluent_kafka import Producer
from .config import KAFKA_BOOTSTRAP_SERVERS, load_config

SAMPLE_OBSERVATIONS = [
    {
        "species_key": 2498387,
        "species_name": "Dendrocygna autumnalis",
        "location": {"lon": 15.9819, "lat": 45.8150},
        "body_size_cm": 48.0,
        "body_temperature_c": 41.2,
        "migration_status": "resident",
        "flight_pattern": "V-formation",
        "habitat": "wetlands"
    },
    {
        "species_key": 2473325,
        "species_name": "Guttera pucherani",
        "location": {"lon": 16.1234, "lat": 45.9876},
        "body_size_cm": 55.0,
        "migration_status": "non-migratory",
        "habitat": "forest"
    },
    {
        "species_key": 2498387,
        "species_name": "Dendrocygna autumnalis",
        "location": {"lon": 15.8765, "lat": 45.7654},
        "body_temperature_c": 40.8,
        "flight_pattern": "solo",
        "habitat": "lakes",
        "wing_span_cm": 85.0
    },
    {
        "species_key": 2473325,
        "species_name": "Guttera pucherani",
        "location": {"lon": 16.0000, "lat": 46.0000},
        "body_size_cm": 52.0,
        "body_temperature_c": 41.0,
        "habitat": "savanna",
        "diet": "omnivore"
    },
    {
        "species_key": 9999999,
        "species_name": "Passer domesticus",
        "location": {"lon": 15.5000, "lat": 45.5000},
        "body_size_cm": 16.0,
        "migration_status": "resident",
        "habitat": "urban",
        "social_behavior": "colonial"
    }
]

def delivery_report(err, msg):
    if err is not None:
        print(f"  Delivery failed: {err}")
    else:
        print(f"  Sent to partition {msg.partition()} offset {msg.offset()}")

def produce_observations(topic, observations=None):
    if observations is None:
        observations = SAMPLE_OBSERVATIONS

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})

    print(f"Producing {len(observations)} observations to topic '{topic}'...")
    for obs in observations:
        producer.produce(
            topic,
            json.dumps(obs).encode("utf-8"),
            callback=delivery_report
        )
        print(f"  Queued: {obs['species_name']}")

    producer.flush()
    print("Done.")

def main():
    config = load_config()
    topic = config["kafka_topic"]
    produce_observations(topic)

if __name__ == "__main__":
    main()