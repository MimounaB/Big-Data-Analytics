# TP06 - Real-Time Data Processing Using Apache Spark Structured Streaming and Apache Flink

## 1. Project Overview

This project demonstrates real-time data processing using Apache Kafka, Apache Spark Structured Streaming, and Apache Flink SQL.

The project covers event ingestion, stream processing, time-based window aggregations, watermarking, checkpoint-based recovery, and late event detection.

## 2. Technologies Used

- Apache Kafka 3.9.1
- Apache Spark 3.5.3
- Apache Flink 1.20.5
- Python 3.11.9
- Java 17
- PySpark
- kafka-python 2.0.2
- Flink Kafka SQL Connector 3.4.0-1.20

## 3. Project Structure

- `producer.py`: Generates campus events and sends them to Kafka.
- `spark_stream.py`: Processes Kafka events using Spark Structured Streaming.
- `task5_late_checkins.py`: Detects late check-in events after 08:15.
- `experiment_A_trigger.py`: Tests processing-time triggers.
- `experiment_B_window.py`: Tests tumbling windows.
- `experiment_C_sliding.py`: Tests sliding windows.
- `experiment_D_watermark.py`: Configures event-time watermarking.
- `experiment_E_recovery.py`: Tests recovery using checkpoints.
- `flink_window.sql`: Contains the Flink SQL table definition and window query.
- `experiment_results/`: Stores experiment observations.
- `screenshots/`: Stores screenshots of project execution.

## 4. Kafka Configuration

- Kafka bootstrap server (local applications): `localhost:9092`
- Kafka internal listener (Flink): `tp05-kafka:19092`
- Topic: `campus-events`
- Number of partitions: 3
- Replication factor: 1

## 5. Requirements Installation

Create and activate a Python virtual environment, then install the dependencies:

```bash
pip install -r requirements.txt
```

## 6. Running the Project

Start the Kafka container and make sure the `campus-events` topic exists.

Run the event producer:

```bash
python producer.py
```

Run the Spark Structured Streaming application:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 spark_stream.py
```

Run the late check-in detection query:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 task5_late_checkins.py
```

## 7. Spark Experiments

The project includes experiments covering:

- Processing-time triggers.
- Tumbling windows.
- Sliding windows.
- Event-time watermarks.
- Checkpoint-based recovery.
- Late check-in event detection.

Additional observations were made by testing different watermark delays and checkpoint configurations.

## 8. Apache Flink SQL

Apache Flink 1.20.5 was deployed using Docker, with one JobManager and one TaskManager.

The Kafka SQL Connector was added to both Flink containers to enable Kafka integration.

The SQL implementation includes:

- A Kafka source table named `campus_events`.
- Event timestamp parsing from ISO-8601 strings.
- A 30-second watermark.
- A one-minute tumbling window.
- Filtering of `check-in` events.
- Aggregation by department.

The query was successfully executed, and the results were displayed in the Flink SQL Client.

The execution and aggregation results are documented in the `screenshots/` directory.

## 9. Additional Concepts

### Watermark Comparison

Different watermark delays, including 10 seconds and 60 seconds, were explored to understand how the allowed lateness affects the processing of out-of-order events.

A shorter watermark delay handles late events more quickly but may exclude events arriving beyond the configured delay.

### Independent Checkpoints

Each independent streaming query requires its own checkpoint location to maintain separate progress and state information and avoid conflicts during recovery.

### Session Windows

A session window can group a student's consecutive activities when the time gap between events is no more than five minutes.

Unlike fixed-duration windows, session windows have dynamic boundaries determined by periods of activity and inactivity.

## 10. Time Zone

The late check-in detection query uses the `Africa/Algiers` time zone to evaluate campus local time.

The producer generates UTC timestamps.

## 11. Results

Experiment observations and execution screenshots are stored in their respective project folders.

The screenshots document Spark execution, Kafka integration, Flink SQL results, and Flink job execution details.