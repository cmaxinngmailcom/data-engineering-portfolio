"""
test_partition_s3.py

Test daily partitioned Parquet writes to Amazon S3
using six sample records across three dates.
"""

from datetime import date
from uuid import uuid4

from sqlserver_to_s3.config import load_config
from sqlserver_to_s3.spark_session import create_spark_session
from sqlserver_to_s3.load import load_data


def main() -> None:

    # Load existing project configuration.
    config = load_config("configs/dev.yaml")

    spark_config = config["spark"]
    aws_config = config["aws"]

    # Dedicated, unique S3 test destination.
    test_path = (
        "s3a://cmaxinn-datalake/"
        "sqlserver-to-s3-pyspark/"
        f"smoke_tests/partition_test/{uuid4().hex}/"
    )

    # Create the existing reusable Spark session.
    spark = create_spark_session(
        app_name="S3 Partition Smoke Test",
        master=spark_config["master"],
        jdbc_driver=spark_config["jdbc_driver"],
        hadoop_aws_package=spark_config["hadoop_aws_package"],
        aws_profile=aws_config["profile"],
        aws_region=aws_config["region"],
    )

    try:
        print("=" * 60)
        print("STARTING S3 PARTITION SMOKE TEST")
        print("=" * 60)
        print(f"Test destination: {test_path}")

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

        # Override the destination in memory only.
        test_config = {
            "output": {
                "target": "s3",
                "s3_parquet_path": test_path,
            }
        }

        # Execute the existing partitioned load.
        load_data(df, test_config)

        # Read partitioned Parquet back from S3.
        print("\nReading partitioned data from S3...")

        result = spark.read.parquet(test_path)

        result.printSchema()
        result.orderBy("id").show(truncate=False)

        # Validate daily partition counts.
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
            raise RuntimeError(
                f"Partition validation failed. "
                f"Expected: {expected}, Actual: {actual}"
            )

        # Verify the physical partition paths.
        folders = {
            path.split("/")[-2]
            for path in result.inputFiles()
        }

        expected_folders = {
            f"datekey={key}" for key in expected
        }

        if folders != expected_folders:
            raise RuntimeError(
                f"Unexpected partition folders: {folders}"
            )

        print("=" * 60)
        print("S3 PARTITION TEST PASSED")
        print("=" * 60)
        print(f"Total records: {sum(actual.values())}")
        print(f"Total partitions: {len(actual)}")
        print("Records per partition: 2")
        print(f"S3 destination: {test_path}")
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()