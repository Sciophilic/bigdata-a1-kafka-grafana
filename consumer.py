from kafka import KafkaConsumer
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
import json

# InfluxDB settings
INFLUX_URL    = "http://localhost:8086"
INFLUX_TOKEN  = "my-super-secret-token"
INFLUX_ORG    = "bigdata07"
INFLUX_BUCKET = "fire_brigade"

influx_client = InfluxDBClient(
    url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG
)
write_api = influx_client.write_api(write_options=SYNCHRONOUS)

# Kafka Consumer
consumer = KafkaConsumer(
    'fire_brigade_topic',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# DERIVED FIELD — classifies response speed (required for Task 2)
def classify_response(seconds):
    if seconds <= 0:
        return 'Unknown'
    elif seconds < 300:
        return 'Fast'       # under 5 minutes
    elif seconds <= 600:
        return 'Normal'     # 5 to 10 minutes
    else:
        return 'Slow'       # over 10 minutes

print("Consumer started — listening on 'fire_brigade_topic'...")
print("Writing enriched data to InfluxDB...")
print("-" * 70)

count = 0

for message in consumer:
    try:
        record = message.value

        # Add derived field
        response_time = float(record.get('response_time', 0))
        record['response_category'] = classify_response(response_time)

        count += 1
        print(f"[{count:>5}] {str(record.get('timestamp',''))[:16]}  |  "
              f"Borough: {str(record.get('borough_name','')):<22}  |  "
              f"Type: {str(record.get('incident_group','')):<17}  |  "
              f"Response: {response_time:>6.0f}s  ->  {record['response_category']}")

        # Write to InfluxDB
        point = (Point("fire_incidents")
            .tag("incident_group",    str(record.get('incident_group', 'Unknown')))
            .tag("borough_name",      str(record.get('borough_name', 'Unknown')))
            .tag("property_category", str(record.get('property_category', 'Unknown')))
            .tag("response_category", str(record.get('response_category', 'Unknown')))
            .field("response_time",   float(record.get('response_time', 0.0)))
            .field("num_pumps",       float(record.get('num_pumps', 1.0)))
            .field("hour_of_call",    int(record.get('hour_of_call', 0)))
            .field("latitude",        float(record.get('latitude', 0.0)))
            .field("longitude",       float(record.get('longitude', 0.0)))
        )
        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)

    except Exception as e:
        print(f"  WARNING: Could not process message: {e}")
        continue