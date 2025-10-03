# Producer sends messages to Kafka asynchronously.

import json
import uuid
from confluent_kafka import Producer

# Kafka producer configuration
producer_config = {
    "bootstrap.servers": "localhost:9092"  # Kafka broker address
}

# Initialize the Kafka producer with the configuration
producer = Producer(producer_config)

# Callback function to report the delivery status of a message
def delivery_report(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")  # Print if there is an error
    else:
        # Print success message with the message value, topic, partition, and offset
        print(f"✅ Delivered {msg.value().decode('utf-8')}")
        # print(dir(msg))
        print(f"✅ Delivered to {msg.topic()} : partition {msg.partition()} : at offset {msg.offset()}")

# Create a sample order dictionary
order = {
    "order_id": str(uuid.uuid4()),  # Unique order ID using UUID
    "user": "Abdullah",                 # User who placed the order
    "item": "Cheese",        # Item ordered
    "quantity": 10                  # Quantity of the item
}

# Convert the order dictionary to JSON string and then encode it to bytes
value = json.dumps(order).encode("utf-8")

# Send the message to the 'orders' topic
producer.produce(
    topic="orders",
    value=value,
    callback=delivery_report  # Attach callback to confirm delivery
)

# Wait for all messages in the producer queue to be delivered
producer.flush()



# flush() ensures all messages are sent before the script exits.

# delivery_report callback is optional but useful for monitoring delivery success/failure.