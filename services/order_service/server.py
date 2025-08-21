import os
import sys
import json
import threading
import time
import uuid

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..')))

import grpc
from concurrent import futures
from kafka import KafkaProducer, KafkaConsumer, errors as kafka_errors
from prometheus_client import start_http_server, Counter, Histogram

import ecommerce_pb2
import ecommerce_pb2_grpc


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ORDERS_TOPIC = os.getenv("ORDERS_TOPIC", "orders")
ORDER_UPDATES_TOPIC = os.getenv("ORDER_UPDATES_TOPIC", "order_updates")

orders_db = {} # {order_id: status}

orders_received = Counter("orders_received_total", "Total orders received by OrderService")
order_status_updates = Counter("order_status_updates_total", "Total status updates consumed by OrderService", ["status"])
order_place_latency = Histogram("order_place_latency_seconds", "Latency for PlaceOrder handler")


def create_kafka_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=5
            )
            return producer
        except kafka_errors.NoBrokersAvailable:
            print("Waiting for Kafka broker...")
            time.sleep(1)


def create_kafka_consumer(topic):
    while True:
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                group_id="order_service_updates",
                auto_offset_reset="earliest",
                enable_auto_commit=True
            )
            return consumer
        except kafka_errors.NoBrokersAvailable:
            print("Waiting for Kafka broker for consumer...")
            time.sleep(1)


class OrderService(ecommerce_pb2_grpc.OrderServiceServicer):
    def __init__(self, producer):
        self.producer = producer

    @order_place_latency.time()
    def PlaceOrder(self, request, context):
        if not request.username or not request.product_name or request.quantity <= 0:
            return ecommerce_pb2.OrderResponse(message="Invalid order fields", success=False)

        order_id = str(uuid.uuid4())
        orders_db[order_id] = "PENDING"
        payload = {
            "order_id": order_id,
            "username": request.username,
            "product": request.product_name,
            "quantity": request.quantity,
            "ts": time.time()
        }
        self.producer.send(ORDERS_TOPIC, payload)
        self.producer.flush()
        orders_received.inc()
        return ecommerce_pb2.OrderResponse(message=f"Order {order_id} placed", success=True)

    def GetOrderStatus(self, request, context):
        status = orders_db.get(request.order_id, "NOT_FOUND")
        return ecommerce_pb2.OrderStatusResponse(order_id=request.order_id, status=status)


def _consume_updates_loop():
    """Background thread: consume order status updates and update orders_db."""
    consumer = create_kafka_consumer(ORDER_UPDATES_TOPIC)
    print(f"OrderService consuming updates from topic '{ORDER_UPDATES_TOPIC}'")
    for msg in consumer:
        try:
            data = msg.value
            oid = data.get("order_id")
            status = data.get("status", "UNKNOWN")
            if oid:
                orders_db[oid] = status
                order_status_updates.labels(status=status).inc()
                print(f"⬅Update: order_id={oid} status={status}")
        except Exception as e:
            print(f"Error processing update message: {e}")


def serve():
    start_http_server(8000)
    print("Prometheus metrics for OrderService on :8000")

    producer = create_kafka_producer()

    t = threading.Thread(target=_consume_updates_loop, daemon=True)
    t.start()

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    ecommerce_pb2_grpc.add_OrderServiceServicer_to_server(OrderService(producer), server)
    server.add_insecure_port('[::]:50053')
    server.start()
    print("Order Service running on port 50053 (Kafka:", KAFKA_BOOTSTRAP, ")")
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
