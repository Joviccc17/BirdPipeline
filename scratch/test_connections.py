import sys
sys.path.insert(0, "src")

from birdpipeline.db import get_db, ensure_indexes
from birdpipeline.storage import ensure_bucket
from birdpipeline.config import load_config
from kafka import KafkaProducer, KafkaConsumer

# Test MongoDB
db = get_db()
db.command("ping")
print("MongoDB: OK")
ensure_indexes()

# Test MinIO
ensure_bucket("bird-audio")
ensure_bucket("classify-logs")
print("MinIO: OK")

# Test Kafka
producer = KafkaProducer(bootstrap_servers="localhost:9092")
producer.send("test-topic", b"hello")
producer.flush()
print("Kafka producer: OK")

consumer = KafkaConsumer(
    "test-topic",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    consumer_timeout_ms=3000
)
for msg in consumer:
    print(f"Kafka consumer: OK — got message: {msg.value}")
    break

print("\nAll connections OK.")