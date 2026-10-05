from pathlib import Path
import time

from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    lit,
    udf,
    when,
    unix_timestamp,
    sum as spark_sum,)

from pyspark.sql.types import (
    LongType,
    DoubleType,
    StringType,
    TimestampType,
)


# ---------------------------------------------------------
# SPARK SESSION
# ---------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Assignment3-Spark")
    .getOrCreate()
)

DATA_PATH = "/opt/spark-data"

# Start total benchmark timer
pipeline_start = time.perf_counter()


# ---------------------------------------------------------
# Canonical schema
# ---------------------------------------------------------

canonical_types = {
    "VendorID": LongType(),
    "tpep_pickup_datetime": TimestampType(),
    "tpep_dropoff_datetime": TimestampType(),
    "passenger_count": DoubleType(),
    "trip_distance": DoubleType(),
    "RatecodeID": DoubleType(),
    "store_and_fwd_flag": StringType(),
    "PULocationID": LongType(),
    "DOLocationID": LongType(),
    "payment_type": LongType(),
    "fare_amount": DoubleType(),
    "extra": DoubleType(),
    "mta_tax": DoubleType(),
    "tip_amount": DoubleType(),
    "tolls_amount": DoubleType(),
    "improvement_surcharge": DoubleType(),
    "total_amount": DoubleType(),
    "congestion_surcharge": DoubleType(),
    "airport_fee": DoubleType(),
}

columns = list(canonical_types.keys())


# ---------------------------------------------------------
# 1. INGESTION + SCHEMA NORMALIZATION
# ---------------------------------------------------------

print("=" * 60)
print("INGESTION + SCHEMA NORMALIZATION")
print("=" * 60)

monthly_dfs = []

for month in sorted(Path(DATA_PATH).glob("yellow_tripdata_*.parquet")):

    path = str(month)

    # Read ONE file at a time so incompatible physical
    # Parquet schemas do not conflict.
    monthly = spark.read.parquet(path)

    expressions = []

    for column_name in columns:

        if column_name in monthly.columns:
            expressions.append(
                col(column_name)
                .cast(canonical_types[column_name])
                .alias(column_name)
            )
        else:
            expressions.append(None)

    # Replace missing columns with typed NULL
    fixed = monthly.select([
        expr
        if expr is not None
        else lit(None).cast(canonical_types[column_name]).alias(column_name)
        for column_name, expr in zip(columns, expressions)
    ])

    monthly_dfs.append(fixed)


# Combine all months
df = monthly_dfs[0]

for monthly in monthly_dfs[1:]:
    df = df.unionByName(monthly)


# ---------------------------------------------------------
# 2. CLEANSING
# ---------------------------------------------------------

print("=" * 60)
print("CLEANSING")
print("=" * 60)

# Remove rows with NULLs in essential trip fields.
# Optional fields such as airport_fee are allowed to be NULL.
required_columns = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "total_amount",
]

df = df.dropna(subset=required_columns)

# Remove exact duplicate records
df = df.dropDuplicates()


# ---------------------------------------------------------
# 3. LOCATION LOOKUP JOIN
# ---------------------------------------------------------

print("=" * 60)
print("LOCATION LOOKUP JOIN")
print("=" * 60)

lookup = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/opt/spark-data/taxi_zone_lookup.csv")
)

pickup_lookup = lookup.select(
    col("LocationID").alias("PULocationID"),
    col("Borough").alias("PU_Borough"),
    col("Zone").alias("PU_Zone"),
    col("service_zone").alias("PU_service_zone")
)

df = df.join(
    pickup_lookup,
    on="PULocationID",
    how="left"
)

print("Location lookup join completed.")


# ---------------------------------------------------------
# 4. PYTHON UDF - AVERAGE SPEED
# ---------------------------------------------------------

print("=" * 60)
print("PYTHON UDF - AVERAGE SPEED")
print("=" * 60)


def calculate_average_speed(distance, pickup, dropoff):

    if distance is None or pickup is None or dropoff is None:
        return None

    duration_hours = (
        (dropoff - pickup).total_seconds() / 3600.0
    )

    if duration_hours <= 0:
        return None

    return float(distance) / duration_hours


average_speed_udf = udf(
    calculate_average_speed,
    DoubleType()
)

df = df.withColumn(
    "average_speed",
    average_speed_udf(
        col("trip_distance"),
        col("tpep_pickup_datetime"),
        col("tpep_dropoff_datetime")
    )
)


# ---------------------------------------------------------
# 5. EXPORT FINAL RESULT
# ---------------------------------------------------------

print("=" * 60)
print("EXPORTING FINAL DATA")
print("=" * 60)

OUTPUT_PATH = "/opt/spark-data/output/spark"

(
    df.write
    .mode("overwrite")
    .parquet(OUTPUT_PATH)
)


# ---------------------------------------------------------
# BENCHMARK RESULT
# ---------------------------------------------------------

pipeline_end = time.perf_counter()

total_time = pipeline_end - pipeline_start


# ---------------------------------------------------------
# 6. PYTHON UDF vs NATIVE SPARK BENCHMARK
# ---------------------------------------------------------
#
# The final output has already been written, so the main
# pipeline timing above is NOT affected by this benchmark.
#
# We now read the final dataset and calculate average speed
# in two ways:
#
#   A. Native Spark SQL expression
#   B. Python UDF
#
# Both calculations use the same input rows and the same
# aggregation, so the difference estimates Python UDF overhead.
# ---------------------------------------------------------

print("=" * 60)
print("PYTHON UDF VS NATIVE SPARK BENCHMARK")
print("=" * 60)

benchmark_df = (
    spark.read
    .parquet(OUTPUT_PATH)
    .select(
        "trip_distance",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime"
    )
)


# ---------------------------------------------------------
# A. Native Spark expression
# ---------------------------------------------------------

print("Running native Spark benchmark...")

native_start = time.perf_counter()

duration_seconds = (
    unix_timestamp(col("tpep_dropoff_datetime"))
    - unix_timestamp(col("tpep_pickup_datetime"))
)

native_speed = when(
    duration_seconds > 0,
    col("trip_distance") / (duration_seconds / 3600.0)
)

native_result = (
    benchmark_df
    .withColumn("average_speed_native", native_speed)
    .agg(spark_sum("average_speed_native"))
    .collect()
)

native_end = time.perf_counter()

native_time = native_end - native_start


# ---------------------------------------------------------
# B. Python UDF
# ---------------------------------------------------------

print("Running Python UDF benchmark...")

udf_start = time.perf_counter()

udf_result = (
    benchmark_df
    .withColumn(
        "average_speed_udf",
        average_speed_udf(
            col("trip_distance"),
            col("tpep_pickup_datetime"),
            col("tpep_dropoff_datetime")
        )
    )
    .agg(spark_sum("average_speed_udf"))
    .collect()
)

udf_end = time.perf_counter()

udf_time = udf_end - udf_start


# ---------------------------------------------------------
# Calculate UDF overhead
# ---------------------------------------------------------

udf_overhead = udf_time - native_time

if native_time > 0:
    udf_overhead_pct = (
        (udf_time - native_time) / native_time
    ) * 100
else:
    udf_overhead_pct = 0


# ---------------------------------------------------------
# Final benchmark summary
# ---------------------------------------------------------

print("=" * 60)
print("SPARK BENCHMARK RESULT")
print("=" * 60)

print("Spark output written to:", OUTPUT_PATH)

print(
    "TOTAL PIPELINE TIME: %.2f seconds"
    % total_time
)

print(
    "NATIVE CALCULATION TIME: %.2f seconds"
    % native_time
)

print(
    "PYTHON UDF TIME: %.2f seconds"
    % udf_time
)

print(
    "PYTHON UDF OVERHEAD: %.2f seconds"
    % udf_overhead
)

print(
    "PYTHON UDF OVERHEAD: %.2f%%"
    % udf_overhead_pct
)

print("=" * 60)