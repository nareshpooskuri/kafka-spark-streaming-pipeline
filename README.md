# Kafka + Spark Structured Streaming Pipeline

> Portfolio project by Naresh Pooskuri, Data Engineer. Built with sample data to demonstrate production-style data engineering patterns.

## Problem

Clickstream events arrive continuously, sometimes late or duplicated, and need near-real-time per-minute counts without double-counting.

## Solution

A Kafka producer publishes events; a Spark Structured Streaming job applies a 10-minute watermark, deduplicates on event ID, and aggregates counts per 1-minute window by event type. A local simulator reproduces the logic without Kafka/Spark.

## Architecture

```mermaid
flowchart LR
    A[Producer] --> B[Kafka topic: events]
    B --> C[Spark Structured Streaming]
    C --> D[Watermark + Dedup]
    D --> E[Per-minute counts]
```

## Tech Stack

Python, Apache Kafka, Spark Structured Streaming, Docker

## How to Run

```bash
python src/simulate.py
pytest
docker compose up -d
python src/producer.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 src/streaming_job.py
```

## Sample Output

```json
{"2026-01-01T10:00": {"click": 1, "view": 1}, "2026-01-01T10:01": {"purchase": 1, "click": 1}}
```

## Author

Naresh Pooskuri — Data Engineer

- GitHub: https://github.com/nareshpooskuri
- LinkedIn: https://linkedin.com/in/naresh-pooskuri-202357200
