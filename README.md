# Real-Time Clickstream Data Pipeline

A production-style Real-Time Data Engineering project that simulates, streams, processes, and stores large-scale clickstream data using Apache Kafka, PySpark Structured Streaming, PostgreSQL, Apache Airflow, and Docker.

The pipeline was benchmarked with up to **1,000,000 streaming events**, achieving sustained throughput of approximately **4,592 events/sec** while validating end-to-end ingestion from Kafka to PostgreSQL.

---

## Project Overview

This project demonstrates an end-to-end streaming data pipeline commonly used in modern data platforms.

The pipeline simulates user clickstream activity, ingests events into Kafka, processes them in real time using Spark Structured Streaming, persists processed records into PostgreSQL, and uses Apache Airflow for orchestration and workflow management.

### Key Objectives

* Build a real-time event-driven architecture
* Process streaming data using Spark Structured Streaming
* Store processed records in PostgreSQL
* Implement workflow orchestration using Apache Airflow
* Demonstrate production-style project organization and logging
* Benchmark and validate large-scale streaming workloads

---

## Architecture

![Architecture Diagram](screenshots/architecture_diagram.png)

---

## Technology Stack

| Category               | Technology                        |
| ---------------------- | --------------------------------- |
| Programming Language   | Python                            |
| Message Broker         | Apache Kafka                      |
| Stream Processing      | Apache Spark Structured Streaming |
| Database               | PostgreSQL                        |
| Workflow Orchestration | Apache Airflow                    |
| Containerization       | Docker                            |
| Big Data Utility       | Hadoop (Winutils)                 |
| Data Format            | JSON                              |
| Query Language         | SQL                               |

---

## Project Structure

```text
RealTimePipeline/
│
├── airflow/
├── config/
├── consumer/
├── data/
├── docs/
├── hadoop/
├── jars/
├── kafka/
├── logs/
├── producer/
├── screenshots/
├── spark/
├── sql/
├── tests/
├── utils/
│
├── README.md
├── requirements.txt
├── .gitignore
├── LICENSE
└── .env
```

---

## Features

* Real-time clickstream event generation
* Apache Kafka event streaming
* Spark Structured Streaming processing
* JSON parsing and transformation
* PostgreSQL integration
* Batch ingestion using foreachBatch()
* Airflow DAG scheduling and orchestration
* Docker-based deployment
* Logging and monitoring support
* Production-style folder structure
* Large-scale benchmark validation

---

## Data Flow

1. Python Producer generates clickstream events.
2. Events are published to a Kafka topic.
3. Spark Structured Streaming consumes Kafka messages.
4. JSON records are parsed and transformed.
5. Processed data is written into PostgreSQL using foreachBatch().
6. Airflow manages scheduling and orchestration workflows.
7. Data becomes available for downstream analytics.

---

## Sample Event

```json
{
    "user_id": 25,
    "product_id": 14,
    "event": "click",
    "timestamp": "2026-06-26T12:30:45"
}
```

---

## Performance Benchmark

The pipeline was benchmarked using progressively larger streaming workloads to evaluate scalability and throughput.

| Events Processed | Processing Time | Throughput       |
| ---------------- | --------------- | ---------------- |
| 50,000           | 11.35 sec       | 4,406 events/sec |
| 100,000          | 22.16 sec       | 4,513 events/sec |
| 250,000          | 55.74 sec       | 4,485 events/sec |
| 500,000          | 112.35 sec      | 4,450 events/sec |
| 1,000,000        | 217.78 sec      | 4,592 events/sec |

### Key Results

* Successfully processed and validated 1,000,000+ streaming events.
* Achieved sustained throughput of approximately 4,500+ events/sec.
* Verified end-to-end ingestion from Kafka through Spark Structured Streaming into PostgreSQL.
* Demonstrated consistent scalability across increasing workloads.

---

## Project Screenshots

### Architecture Diagram

![Architecture](screenshots/architecture_diagram.png)

### Apache Kafka Infrastructure

![Kafka](screenshots/kafka_running.png)

### Kafka Producer

![Producer](screenshots/producer_running.png)

### Kafka Consumer

![Consumer](screenshots/consumer_running.png)

### Spark Structured Streaming

![Spark](screenshots/spark_streaming.png)

### PostgreSQL Data Verification

![PostgreSQL](screenshots/postgres_count.png)

### 1 Million Event Benchmark

![Benchmark](screenshots/benchmark_1m_events.png)

### PostgreSQL Validation (1M Events)

![PostgreSQL Validation](screenshots/postgres_validation_1m.png)

### Apache Airflow Dashboard

![Airflow](screenshots/airflow_dashboard.png)

---

## Running the Project

### Start Kafka

```bash
docker compose up -d
```

### Start Producer

```bash
python -m producer.producer
```

### Start Consumer (Optional)

```bash
python -m consumer.consumer
```

### Start Spark Streaming

```bash
python -m spark.stream_reader
```

### Start Airflow

```bash
cd airflow
docker compose up -d
```

---

## Database Verification

```sql
SELECT COUNT(*) AS total_events
FROM clickstream_data;

SELECT *
FROM clickstream_data
LIMIT 10;
```

---

## Skills Demonstrated

* Apache Kafka
* Apache Spark Structured Streaming
* Apache Airflow
* PostgreSQL
* Docker
* Event-Driven Architecture
* Real-Time Data Processing
* Batch Processing with foreachBatch()
* Data Pipeline Development
* SQL
* JSON Processing
* Streaming Analytics
* Data Engineering Fundamentals

---

## Future Enhancements

* Amazon S3 Data Lake Integration
* Delta Lake
* Databricks
* Snowflake
* Apache Iceberg
* Grafana Monitoring
* CI/CD using GitHub Actions
* Kubernetes Deployment

---

## Author

**Harshit Verma**

B.Tech – Artificial Intelligence and Data Science Engineering

Aspiring Data Engineer
