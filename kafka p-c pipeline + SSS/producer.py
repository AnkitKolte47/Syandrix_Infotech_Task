from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

names = ["Ankit", "Rahul", "Priya", "Neha", "Aman"]
cities = ["Mumbai", "Pune", "Delhi", "Bangalore"]

while True:

    data = {
        "id": random.randint(1, 100),
        "name": random.choice(names),
        "city": random.choice(cities),
        "salary": random.randint(30000, 100000)
    }

    producer.send("employee-topic", value=data)

    print("Sent:", data)

    time.sleep(2)