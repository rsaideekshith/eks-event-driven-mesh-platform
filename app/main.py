import os, json, time, threading
from fastapi import FastAPI
from kafka import KafkaProducer, KafkaConsumer

app = FastAPI(title="EKS Event-Driven Streaming Service")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "my-cluster-kafka-bootstrap.kafka.svc:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders-events")
VERSION = os.getenv("APP_VERSION", "v1")

@app.get("/health")
def health():
    return {"status": "healthy", "version": VERSION}

@app.post("/publish/{count}")
def publish_events(count: int = 10):
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    for i in range(count):
        producer.send(TOPIC, {"order_id": i, "source": VERSION, "ts": time.time()})
    producer.flush()
    return {"published": count, "topic": TOPIC, "version": VERSION}

def consume_loop():
    while True:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP,
                group_id="orders-workers",
                auto_offset_reset="earliest",
                value_deserializer=lambda m: json.loads(m.decode("utf-8"))
            )
            for msg in consumer:
                print(f"[{VERSION}] Processed event: {msg.value}", flush=True)
                time.sleep(0.5)
        except Exception as e:
            print(f"Waiting for Kafka broker: {e}", flush=True)
            time.sleep(5)

if os.getenv("RUN_CONSUMER", "false").lower() == "true":
    threading.Thread(target=consume_loop, daemon=True).start()
