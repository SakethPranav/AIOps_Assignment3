# DA3408 Assignment 3 — Spark vs Ray

## Spark Implementation

This repository contains the Spark implementation for DA3408 Assignment 3: **Spark vs. Ray — The Data Engineering Duel**.

The project processes NYC Yellow Taxi trip data using a distributed Apache Spark cluster. The pipeline performs data ingestion, schema normalization, cleaning, deduplication, lookup enrichment, average-speed calculation using a Python UDF, and Parquet export.

## Dataset

- 36 monthly Parquet files
- January 2022 to December 2024
- 119,136,044 taxi-trip records
- NYC Taxi Zone lookup CSV

The monthly Parquet files have some physical schema differences. Each file is therefore normalized to a common schema before being combined.

## Spark Pipeline

```text
36 Parquet Files
       ↓
Schema Normalization
       ↓
Union
       ↓
Required-Field Cleaning
       ↓
Duplicate Removal
       ↓
Timestamp Normalization
       ↓
Taxi Zone Lookup Join
       ↓
Average Speed Python UDF
       ↓
Parquet Export
```

### Data Quality

| Stage | Rows |
|---|---:|
| Initial input | 119,136,044 |
| Removed by required-field null filtering | 0 |
| Duplicate rows removed | 7 |
| Final rows | 119,136,037 |
| Rows after location join | 119,136,037 |

### Taxi Zone Join

The cleaned taxi data is joined with the NYC Taxi Zone lookup using `PULocationID`. The lookup adds Borough, Zone, and service-zone information. A left join is used so that the original taxi-trip records are retained.

### Average Speed

A custom Python UDF calculates:

```text
Average Speed = Trip Distance / Trip Duration in Hours
```

The UDF returns a null value for missing values or non-positive trip durations.

## Spark Cluster

| Component | Configuration |
|---|---|
| Spark version | 3.3.4 |
| Master | 1 |
| Workers | 2 |
| Worker A | 1 core, 1 GiB |
| Worker B | 1 core, 1 GiB |
| Executors | 2 |
| Executor memory | 768 MiB each |

The `screenshots/` folder contains Spark Master UI and execution evidence.

## Benchmark Results

| Metric | Result |
|---|---:|
| Input files | 36 |
| Input rows | 119,136,044 |
| Final rows | 119,136,037 |
| Duplicates removed | 7 |
| Pipeline runtime | **573.07 seconds** |
| Runtime | **9 min 33.07 sec** |
| Peak Worker A CPU | **382.91%** |
| Peak Worker B CPU | **388.80%** |
| Peak Worker A memory | **~1.505 GiB** |
| Peak Worker B memory | **~1.529 GiB** |

CPU and memory were monitored during execution using container-level resource monitoring. CPU values can exceed 100% because the measurement is relative to a single CPU core.

## Output

The final processed dataset is written as **Snappy-compressed Parquet**.

Output location inside the Spark containers:

```text
/opt/spark-data/output/spark
```

The output contains the cleaned taxi-trip records, Taxi Zone lookup information, and the calculated `average_speed` feature.

## Repository Structure

```text
.
├── README.md
├── spark_clean.py
├── ray_clean.py
├── spark_resource_log.txt
└── screenshots/
```

- `spark_clean.py` — Complete Spark pipeline.
- `ray_clean.py` — Initial/incomplete Ray implementation.
- `spark_resource_log.txt` — CPU and memory measurements from the Spark benchmark.
- `screenshots/` — Spark UI, benchmark, and execution screenshots.
- `README.md` — Project documentation.

## Running the Spark Pipeline

Make sure the Docker Spark cluster is running.

```bash
docker compose ps
```

Then run:

```bash
docker exec spark_master   /opt/spark/bin/spark-submit   --master spark://spark-master:7077   --conf spark.executor.cores=1   --conf spark.executor.memory=768m   --conf spark.driver.memory=768m   --conf spark.sql.shuffle.partitions=2   --conf spark.default.parallelism=2   /opt/spark-apps/spark_clean.py
```

The processed output will be written to:

```text
/opt/spark-data/output/spark
```

## Resource Monitoring

CPU and memory usage were recorded for:

```text
spark_master
spark_worker_a
spark_worker_b
```

The measurements are stored in:

```text
spark_resource_log.txt
```

## Ray Status

An initial Ray implementation is included as `ray_clean.py`, but it was not completed and benchmarked to the same standard as the Spark implementation.

Therefore, no final Spark-vs-Ray performance winner is claimed.

## Key Result

The completed Spark implementation processes the full **119.1 million-row** dataset using a two-worker Spark cluster.

**Final runtime: 573.07 seconds (~9 minutes 33 seconds)**

**Peak worker CPU: 388.80%**

**Peak worker memory: ~1.53 GiB**
