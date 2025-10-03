# Kafka Demo with Python Producer and Consumer

This project demonstrates a Kafka setup in KRaft mode (no Zookeeper) with Python producer and consumer scripts. It is containerized using Docker Compose for easy setup and development.

---

## Project Structure

```

kafka-project/
├── producer.py          # Python script to produce JSON messages to Kafka
├── consumer.py          # Python script to consume messages from Kafka
├── docker-compose.yml   # Docker Compose configuration for Kafka
└── README.md            # Project documentation

````

---

## Features

- Kafka in KRaft mode (self-managed metadata, no Zookeeper).
- Kafka accessible from host machine (`localhost:9092`) for Python scripts.
- Python producer sends JSON messages representing orders.
- Python consumer reads messages in real-time and prints them to the console.
- Docker volumes persist Kafka data across restarts.

---

## Requirements

- Docker & Docker Compose installed
- Python 3.9+ (for producer/consumer)
- `confluent_kafka` Python library

Install Python dependencies:

```bash
pip install confluent-kafka
````

---

## Setup and Run

### 1. Start Kafka with Docker Compose

```bash
docker-compose up -d
```

This will start a single Kafka broker in KRaft mode.

### 2. Produce Messages (from host)

```bash
python producer.py
```

* Sends sample JSON messages (orders) to the Kafka `orders` topic.

### 3. Consume Messages (from host)

```bash
python consumer.py
```

* Reads messages from the `orders` topic and prints them in the console.

---

## Python Scripts Overview

### Producer

* Sends JSON-encoded messages asynchronously to Kafka.
* Uses a delivery callback to monitor message delivery success/failure.
* Sample order message structure:

```json
{
  "order_id": "UUID",
  "user": "username",
  "item": "item_name",
  "quantity": 10
}
```

### Consumer

* Subscribes to `orders` topic.
* Reads messages in a loop using `poll()`.
* Prints messages in readable format:

```
📦 Received order: 10 x cheese from Abdullah
```

* Handles `KeyboardInterrupt` to close gracefully.

---

## Kafka Networking Notes

* Kafka advertises a listener for host access: `PLAINTEXT://localhost:9092`.
* Python scripts on the host connect using this address.
* No Docker-internal networking is required since no UI or other containers consume messages.

---

## Clean Up

Stop and remove containers and volumes:

```bash
docker-compose down -v
```