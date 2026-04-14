from kafka import KafkaConsumer
import json
import psycopg2

consumer = KafkaConsumer(
    'test-topic',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

conn = psycopg2.connect(
    dbname="mydb",
    user="user",
    password="password",
    host="127.0.0.1",
    port="5433"
)

cursor = conn.cursor()

for message in consumer:
    data = message.value
    print(f"Received: {data}")

    # Simple validation
    if "user_id" not in data:
        continue

    cursor.execute(
        "INSERT INTO events (user_id, event, value) VALUES (%s, %s, %s)",
        (data["user_id"], data["event"], data["value"])
    )
    conn.commit()