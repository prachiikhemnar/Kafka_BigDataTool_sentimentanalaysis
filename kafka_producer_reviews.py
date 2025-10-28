import pandas as pd
from kafka import KafkaProducer
import json
import time

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Load your CSV
df = pd.read_csv(r'C:\kafka\sentiment-score.csv')  # <-- update path if needed

# Stream each row to Kafka
for _, row in df.iterrows():
    message = {
        "text": row['Text'],      # review text
        "score": row.get('Score', 0)  # optional numeric score
    }
    producer.send('tweets', message)
    time.sleep(0.2)  # small delay to simulate streaming

print("All reviews sent to Kafka topic 'tweets'.")
producer.flush()
