import os
import time
import ray
import pandas as pd

from ray.data import read_parquet
from ray.data.aggregate import Sum

# ============================================================
# CONFIG
# ============================================================

DATA_DIR = "/home/pranav/assignment3/data"
LOOKUP_FILE = os.path.join(DATA_DIR, "taxi_zone_lookup.csv")
OUTPUT_DIR = os.path.join(DATA_DIR, "output", "ray")

# Files are mounted/visible from the host.
# Ray workers must be able to access these paths.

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


# ============================================================
# AVERAGE SPEED FUNCTION
# ============================================================

def calculate_average_speed(df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculate average speed in miles/hour.

    This is intentionally implemented as a Python function
    to satisfy the custom Python transformation requirement.
    """

    pickup = pd.to_datetime(
        df["tpep_pickup_datetime"],
        errors="coerce"
    )

    dropoff = pd.to_datetime(
        df["tpep_dropoff_datetime"],
        errors="coerce"
    )

    duration_hours = (
        (dropoff - pickup).dt.total_seconds() / 3600.0
    )

    df["average_speed"] = (
        df["trip_distance"] / duration_hours
    )

    df.loc[
        duration_hours <= 0,
        "average_speed"
    ] = None

    return df


# ============================================================
# CANONICAL SCHEMA
# ============================================================

def normalize_schema(df: pd.DataFrame) -> pd.DataFrame:

    integer_columns = [
        "VendorID",
        "PULocationID",
        "DOLocationID",
        "payment_type",
    ]

    float_columns = [
        "trip_distance",
        "fare_amount",
        "total_amount",
    ]

    for col in integer_columns:
        if col in df.columns:
            df[col] = pd.to_numeric(
                df[col],
                errors="coerce"
            ).astype("Int64")

    for col in float_columns:
        if col in df.columns:
            df[col] = pd.to_numeric(
                df[col],
                errors="coerce"
            )

    for col in [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
    ]:
        if col in df.columns:
            df[col] = pd.to_datetime(
                df[col],
                errors="coerce"
            )

    return df


# ============================================================
# READ ONE PARQUET FILE
# ============================================================

def read_and_normalize(path):

    df = pd.read_parquet(path)

    df = normalize_schema(df)

    return df


# ============================================================
# MAIN
# ============================================================

def main():

    start_time = time.perf_counter()

    print("=" * 70)
    print("RAY CLAIM / TAXI DATA PIPELINE")
    print("=" * 70)

    # --------------------------------------------------------
    # Start / connect to Ray
    # --------------------------------------------------------

    ray.init(address="auto")

    print("\nRay cluster:")
    print(ray.cluster_resources())

    # --------------------------------------------------------
    # Discover monthly Parquet files
    # --------------------------------------------------------

    parquet_files = sorted([
        os.path.join(DATA_DIR, f)
        for f in os.listdir(DATA_DIR)
        if f.endswith(".parquet")
    ])

    print(f"\nParquet files found: {len(parquet_files)}")

    if len(parquet_files) == 0:
        raise RuntimeError("No Parquet files found.")

    # --------------------------------------------------------
    # INGESTION
    # --------------------------------------------------------

    print("\nReading Parquet files...")

    datasets = []

    for path in parquet_files:

        print("  ", os.path.basename(path))

        ds = read_parquet(path)

        # Normalize each monthly file separately because
        # source files have slightly different physical schemas.
        ds = ds.map_batches(
            normalize_schema,
            batch_format="pandas",
            batch_size=100_000,
        )

        datasets.append(ds)

    # Sequential union because Ray 2.59 does not provide
    # ray.data.union() as a top-level function.
    df = datasets[0]

    for ds in datasets[1:]:
        df = df.union(ds)

    input_count = df.count()

    print(f"\nInput rows: {input_count:,}")

    # --------------------------------------------------------
    # CLEANING
    # --------------------------------------------------------

    print("\nCleaning...")

    # Required-column null filtering
    df = df.filter(
        lambda row: all(
            pd.notna(row.get(c))
            for c in required_columns
        )
    )

    after_null_filter = df.count()

    print(
        f"After required-null filter: "
        f"{after_null_filter:,}"
    )

    # --------------------------------------------------------
    # DEDUPLICATION
    # --------------------------------------------------------

    print("\nRemoving duplicates...")

    # Global deduplication.
    #
    # Ray Data does not have the same dropDuplicates()
    # API as Spark, so use groupby over all columns.
    #
    # This creates one representative row per unique record.

    all_columns = df.schema().names

    df = (
        df.groupby(all_columns)
          .aggregate()
    )

    # NOTE:
    # If the above groupby API is unsupported in the installed
    # Ray version, we will replace this section with a
    # repartition + pandas-based global deduplication.

    after_dedup = df.count()

    print(
        f"After deduplication: "
        f"{after_dedup:,}"
    )

    # --------------------------------------------------------
    # LOOKUP JOIN
    # --------------------------------------------------------

    print("\nReading taxi zone lookup...")

    lookup = pd.read_csv(LOOKUP_FILE)

    lookup = lookup[
        [
            "LocationID",
            "Borough",
            "Zone",
            "service_zone",
        ]
    ].rename(
        columns={
            "LocationID": "PULocationID"
        }
    )

    lookup["PULocationID"] = pd.to_numeric(
        lookup["PULocationID"],
        errors="coerce"
    ).astype("Int64")

    lookup_ds = ray.data.from_pandas(lookup)

    print("\nJoining with location lookup...")

    df = df.join(
        lookup_ds,
        "left_outer",
        2,
        on=("PULocationID",)
    )

    after_join = df.count()

    print(
        f"After lookup join: "
        f"{after_join:,}"
    )

    # --------------------------------------------------------
    # PYTHON TRANSFORMATION
    # --------------------------------------------------------

    print("\nCalculating average speed...")

    df = df.map_batches(
        calculate_average_speed,
        batch_format="pandas",
        batch_size=100_000,
    )

    # Force execution
    final_count = df.count()

    print(
        f"Final rows: "
        f"{final_count:,}"
    )

    # --------------------------------------------------------
    # EXPORT
    # --------------------------------------------------------

    print("\nWriting Parquet output...")

    # Remove previous output if it exists.
    if os.path.exists(OUTPUT_DIR):
        import shutil
        shutil.rmtree(OUTPUT_DIR)

    df.write_parquet(OUTPUT_DIR)

    # --------------------------------------------------------
    # TOTAL TIME
    # --------------------------------------------------------

    total_time = time.perf_counter() - start_time

    print("\n" + "=" * 70)
    print("RAY PIPELINE COMPLETE")
    print("=" * 70)

    print(
        f"Input rows       : {input_count:,}"
    )

    print(
        f"After null filter: {after_null_filter:,}"
    )

    print(
        f"After dedup      : {after_dedup:,}"
    )

    print(
        f"After join       : {after_join:,}"
    )

    print(
        f"Final rows       : {final_count:,}"
    )

    print(
        f"TOTAL PIPELINE TIME: {total_time:.2f} seconds"
    )

    print(
        f"Output           : {OUTPUT_DIR}"
    )

    print("=" * 70)

    ray.shutdown()


if __name__ == "__main__":
    main()