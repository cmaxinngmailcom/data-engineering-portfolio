from datetime import date

from pyspark.sql import SparkSession
from sqlserver_to_s3.load import load_data


spark = (
    SparkSession.builder
    .appName("Local Partition Test")
    .master("local[2]")
    .getOrCreate()
)

try:
    # Create six records across three dates.
    data = [
        (1, "Alice", date(2024, 1, 1)),
        (2, "Bob", date(2024, 1, 1)),
        (3, "Charlie", date(2024, 1, 2)),
        (4, "David", date(2024, 1, 2)),
        (5, "Emma", date(2024, 1, 3)),
        (6, "Frank", date(2024, 1, 3)),
    ]

    df = spark.createDataFrame(
        data,
        ["id", "name", "load_date"]
    )

    # Use a dedicated local test destination.
    config = {
        "output": {
            "target": "local",
            "local_parquet_path": "output/partition_test"
        }
    }

    # Execute your existing load.py.
    load_data(df, config)

    # Read the partitioned Parquet files.
    result = spark.read.parquet("output/partition_test")

    result.printSchema()

    result.orderBy("id").show()

    # Validate partition counts.
    counts = result.groupBy("datekey").count()

    counts.orderBy("datekey").show()

    actual = {
        str(row["datekey"]): row["count"]
        for row in counts.collect()
    }

    expected = {
        "20240101": 2,
        "20240102": 2,
        "20240103": 2,
    }

    if actual != expected:
        raise RuntimeError(f"Unexpected partitions: {actual}")

    print("LOCAL PARTITION TEST PASSED")

finally:
    spark.stop()