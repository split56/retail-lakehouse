# E-commerce Lakehouse — Batch & Streaming Analytics

## Project Overview

An end-to-end data engineering project implementing a lakehouse architecture for e-commerce analytics using Apache Spark, Apache Iceberg, Kafka and object storage.

## Objectives

- Integrate historical batch data and continuously arriving business events.
- Implement Bronze, Silver and Gold data layers.
- Support incremental processing, CDC, deduplication and late-arriving data.
- Demonstrate Iceberg time travel, schema evolution and partition evolution.
- Optimize analytical performance through partition pruning and file compaction.
- Implement automated data quality checks and failure recovery.

## Technology Stack

- Python and PySpark
- Apache Spark
- Apache Iceberg
- Apache Kafka
- Apache Parquet
- PostgreSQL
- MinIO
- Docker

## Architecture

Source Systems → Ingestion → Bronze → Silver → Gold → Analytics

