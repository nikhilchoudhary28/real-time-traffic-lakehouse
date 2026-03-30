# 🚦 Real-Time Traffic Analytics: A Medallion Lakehouse Project

This project implements an end-to-end data engineering pipeline using **Apache Spark**, **Kafka**, and **Delta Lake** to process simulated real-time traffic data. 

## 🏗️ Architecture
The project follows the **Medallion Architecture**, ensuring data quality as it moves from raw ingestion to business-ready aggregates.

1. **Producer (Chaos Engineering):** A Python script generating "dirty" traffic events (schema drift, "FAST" strings, null values, and negative speeds) to test pipeline resilience.
2. **Bronze Layer (Raw):** Spark Structured Streaming captures raw Kafka events into Delta Lake, preserving full history.
3. **Silver Layer (Cleaned):** Batch processing to handle type casting, string-to-int conversion (fixing the "FAST" bug), and timestamp normalization.
4. **Gold Layer (Aggregated):** Business-level aggregates providing average speed and congestion levels per city zone.

## 🛠️ Tech Stack
* **Engine:** Apache Spark 3.5.1
* **Streaming:** Confluent Kafka
* **Storage:** Delta Lake (ACID Transactions, Time Travel)
* **Environment:** Docker & Docker Compose
* **Visualization:** Power BI

## 🚀 Key Learning Outcomes
* **Data Quality:** Implemented robust cleaning logic to handle 30% "dirty" data rates.
* **Stream-to-Batch:** Successfully bridged real-time ingestion with batch transformation.
* **Infrastructure:** Managed a 6-container ecosystem with Hive Metastore integration.