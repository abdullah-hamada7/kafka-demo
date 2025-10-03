# Consumer subscribes to one or more Kafka topics and reads messages.

import json
from confluent_kafka import Consumer

# Kafka consumer configuration
consumer_config = {
    "bootstrap.servers": "localhost:9092",  # Kafka broker address
    "group.id": "order-tracker",           # Consumer group ID
    "auto.offset.reset": "earliest"        # Start reading from the earliest message if no offset is committed
}

# Initialize Kafka consumer with the configuration
consumer = Consumer(consumer_config)

# Subscribe to the 'orders' topic
consumer.subscribe(["orders"])

print("🟢 Consumer is running and subscribed to orders topic")

try:
    while True:
        # Poll Kafka for messages (timeout 1 second)
        msg = consumer.poll(1.0)
        if msg is None:
            continue  # No message received; continue polling
        if msg.error():
            print("❌ Error:", msg.error())  # Print any errors
            continue

        # Decode the message value from bytes to string
        value = msg.value().decode("utf-8")
        # Convert JSON string back to Python dictionary
        order = json.loads(value)
        # Print a formatted order message
        print(f"📦 Received order: {order['quantity']} x {order['item']} from {order['user']}")
except KeyboardInterrupt:
    # Handle Ctrl+C gracefully
    print("\n🔴 Stopping consumer")
finally:
    # Close the consumer to commit offsets and clean up resources
    consumer.close()



# auto.offset.reset: "earliest" ensures the consumer reads all messages from the beginning if no previous offsets exist.

# poll() is used to fetch messages in a loop.

# KeyboardInterrupt handling allows clean shutdown of the consumer.