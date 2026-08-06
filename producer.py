import pandas as pd
import json
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Load dataset
df = pd.read_csv('london_fire_brigade.csv')
df = df.dropna(subset=['timestamp_of_call', 'incident_group', 'borough_name'])
print(f"Dataset loaded: {len(df)} records ready to send")

# Create Kafka Producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    retries=3
)

TOPIC_NAME = 'fire_brigade_topic'
print(f"Sending to Kafka topic: '{TOPIC_NAME}'")
print("-" * 60)

sent = 0
errors = 0

for idx, row in df.iterrows():
    try:
        message = {
            'timestamp':         str(row['timestamp_of_call']),
            'incident_group':    str(row['incident_group']),
            'property_category': str(row.get('property_category', 'Unknown')),
            'borough_name':      str(row['borough_name']),
            'hour_of_call':      int(row['hour_of_call']) if pd.notna(row['hour_of_call']) else 0,
            'num_pumps':         float(row['num_pumps_attending'])
                                 if pd.notna(row.get('num_pumps_attending')) else 1.0,
            'response_time':     float(row['first_pump_arriving_attendance_time'])
                                 if pd.notna(row.get('first_pump_arriving_attendance_time')) else 0.0,
            'latitude':          float(row['latitude'])
                                 if pd.notna(row.get('latitude')) else 0.0,
            'longitude':         float(row['longitude'])
                                 if pd.notna(row.get('longitude')) else 0.0,
        }

        producer.send(TOPIC_NAME, value=message)
        sent += 1
        print(f"[{sent:>5}] Sent -> Borough: {row['borough_name']:<22} | "
              f"Type: {row['incident_group']:<17} | "
              f"Response: {message['response_time']:.0f}s")

        time.sleep(0.1)  # 10 records per second

    except (KafkaError, ValueError, TypeError) as e:
        errors += 1
        print(f"  WARNING: Skipped row {idx}: {e}")
        continue

producer.flush()
print("-" * 60)
print(f"Done. Sent: {sent} records | Skipped: {errors} errors")