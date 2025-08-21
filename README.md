# gRPC E-Commerce Microservices  

This project demonstrates a **microservices-based e-commerce system** built with **gRPC**, **Apache Kafka**, **Prometheus**, and **Docker**. It is designed to showcase knowledge of distributed systems, asynchronous processing, monitoring, and containerization.  

---

## Overview  

The application simulates an **e-commerce platform** with three core microservices:  

1. **User Service**  
   - Manages user registration and retrieval.  
   - Exposes gRPC endpoints for creating and fetching users.  

2. **Product Service**  
   - Handles product catalog.  
   - Provides gRPC endpoints to add and fetch products.  

3. **Order Service**  
   - Accepts orders from clients via gRPC.  
   - Publishes order events to **Kafka** for asynchronous processing.  
   - Consumes order events in a **worker process**.  
   - Exposes **Prometheus metrics** for monitoring order processing.  

---

## Technologies Used  

- **gRPC**: High-performance Remote Procedure Call (RPC) framework for communication between microservices.  
- **Protocol Buffers (Protobuf)**: Interface Definition Language (IDL) used to define data structures and gRPC services.  
- **Apache Kafka**: Distributed messaging system used for asynchronous event processing.  
- **Prometheus**: Monitoring system that collects and visualizes metrics.  
- **Docker & Docker Compose**: Containerization of Kafka and Zookeeper for reproducible environments.  
- **Python**: Core programming language used for implementing services.  

---

## Features  

- **Microservice Communication via gRPC**: Services interact using RPCs defined in `.proto` files.  
- **Asynchronous Processing with Kafka**: Orders are placed via gRPC but processed asynchronously through Kafka topics.  
- **Monitoring with Prometheus**: Order Service exposes metrics on order counts, failures, and processing times.  
- **Containerized Kafka and Zookeeper**: Simplified setup with Docker Compose.  

---

## Setup Instructions  

### 1. Clone the repository  

```bash
git clone https://github.com/your-username/grpc-ecommerce.git
cd grpc-ecommerce
```
### 2. Start Kafka and Zookeeper

```bash
docker-compose up -d
```
### 3. Install Dependencies

Each service has its own requirements.txt. For example, for the user service:
```bash
cd services/user_service
pip install -r requirements.txt
```
Repeat for product_service, order_service, and client.

### 4. Run Services

Run each service in a separate terminal
```bash
python services/user_service/server.py
python services/product_service/server.py
python services/order_service/server.py
python services/order_service/worker.py
```
### 5. Run Client

---

## Prometheus Metrics

The Order Service exposes metrics at:
```bash
http://localhost:8000/metrics
```
---
