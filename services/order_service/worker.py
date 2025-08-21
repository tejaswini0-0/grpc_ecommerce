import os
import json
import time
import random
from kafka import KafkaConsumer, KafkaProducer, errors as kafka_errors
from prometheus_client import start_http_server, Counter, Histogram

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ORDERS_TOPIC = os.getenv("ORDERS_TOPIC", "orders")
ORDER_UPDATES_TOPIC = os.getenv("ORDER_UPDATES_TOPIC", "order_updates")

orders_processed = Counter("worker_orders_processed_total", "Total orders processed by worker", ["result"])
processing_time = Histogram("worker_order_processing_seconds", "Simulated order processing time")


def create_consumer():
    while True:
        try:
            c = KafkaConsumer(
                ORDERS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                group_id="order_workers",
                auto_offset_reset="earliest",
                enable_auto_commit=True
            )
            return c
        except kafka_errors.NoBrokersAvailable:
            print("Worker waiting for Kafka broker...")
            time.sleep(1)


def create_producer():
    while True:
        try:
            p = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=5
            )
            return p
        except kafka_errors.NoBrokersAvailable:
            print("Worker waiting for Kafka broker (producer)...")
            time.sleep(1)


def main():
    # Expose worker metrics on :8001
    start_http_server(8001)
    print("Prometheus metrics for Worker on :8001")

    consumer = create_consumer()
    producer = create_producer()
    print(f"Worker consuming from '{ORDERS_TOPIC}', producing to '{ORDER_UPDATES_TOPIC}'")

    for msg in consumer:
        order = msg.value
        oid = order.get("order_id")
        try:
            with processing_time.time():
                time.sleep(random.uniform(0.3, 1.2))
                if random.random() < 0.1:
                    status = "FAILED"
                    orders_processed.labels(result="failed").inc()
                else:
                    status = "COMPLETED"
                    orders_processed.labels(result="completed").inc()

            update = {"order_id": oid, "status": status, "processed_ts": time.time()}
            producer.send(ORDER_UPDATES_TOPIC, update)
            producer.flush()
            print(f"Processed order {oid} -> {status}")

        except Exception as e:
            orders_processed.labels(result="error").inc()
            err_update = {"order_id": oid, "status": "ERROR", "error": str(e), "processed_ts": time.time()}
            producer.send(ORDER_UPDATES_TOPIC, err_update)
            producer.flush()
            print(f"Worker error on order {oid}: {e}")


if __name__ == "__main__":
    main()
