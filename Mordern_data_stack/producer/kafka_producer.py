from kafka import KafkaProducer
import json
import time
import random

# Initialize the Kafka Producer
producer = KafkaProducer(
    bootstrap_servers='kafka:9092',  # Note: Lowercase 'kafka' matches your docker-compose service name
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = ["Laptop", "Phone", "Tablet", "Watch"]

print("Starting to produce sample messages...")

# Generate a finite batch of messages (e.g., 50 records) instead of looping infinitely
for i in range(50):
    data = {
        "order_id": random.randint(1000, 9999),
        "product": random.choice(products),
        "price": round(random.uniform(100, 2000), 2),
        "timestamp": time.time()
    }

    producer.send("orders", value=data)
    print(f"Sent ({i+1}/50): {data}")
    time.sleep(0.1)  # Small delay so it runs quickly but smoothly

# Crucial: Ensure all messages are completely pushed to the broker before closing
producer.flush()
producer.close()

print("Successfully produced 50 messages. Exiting cleanly.")