from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def generate_data():
    return {
        "user_id": random.randint(1, 100),
        "event": "click",
        "value": random.random()
    }

while True:
    data = generate_data()
    print(f"Sending: {data}")
    producer.send('test-topic', data)
    time.sleep(2)