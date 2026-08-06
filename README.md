# Assignment 1 — Real-Time Data Streaming Pipeline with Apache Kafka + Grafana

Real-time pipeline that streams the London Fire Brigade dataset through Kafka, enriches it, stores it in InfluxDB, and visualises it live on a Grafana dashboard.

## Pipeline
Dataset (CSV) → Kafka Producer → Kafka Topic → Kafka Consumer → InfluxDB → Grafana

## Requirements
- Docker Desktop
- Python 3.9+

## Files
- `producer.py` — reads the dataset and publishes records to Kafka
- `consumer.py` — reads from Kafka, enriches records, writes to InfluxDB
- `docker-compose.yml` — spins up Kafka, Zookeeper, InfluxDB, and Grafana
- `london_fire_brigade.csv` — dataset used for this assignment
- `requirements.txt` — Python dependencies

## How to run

1. **Open Docker Desktop**
   Make sure the Docker Desktop app is open and running (check the whale icon in your system tray). The commands below won't work if Docker Desktop isn't running.

2. **Start the infrastructure**
   ```
   docker-compose up -d
   ```
   Check everything is running:
   ```
   docker ps
   ```
   You should see containers for Kafka, Zookeeper, InfluxDB, and Grafana.

2. **Install Python dependencies**
   ```
   pip install -r requirements.txt
   ```

3. **Start the producer** (in one terminal)
   ```
   python producer.py
   ```

4. **Start the consumer** (in a second terminal)
   ```
   python consumer.py
   ```

5. **View data in InfluxDB**
   Open `http://localhost:8086` and check the Data Explorer to confirm data is arriving.

6. **View the Grafana dashboard**
   Open `http://localhost:3000` (default login: `admin` / `admin`), connect the InfluxDB data source if not already connected, and open the dashboard.

7. **Stop everything when done**
   ```
   docker-compose down
   ```

## Notes
- Update InfluxDB/Grafana credentials in `docker-compose.yml` if you change the defaults.
- If a port is already in use, stop the conflicting service or change the port mapping in `docker-compose.yml`.