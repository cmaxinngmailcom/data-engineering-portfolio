"""
test_s3_write.py

Small S3 connectivity test.

This script validates:

- Hadoop AWS connector
- AWS credentials
- AWS profile configuration
- Amazon S3 write permissions
- Parquet write
- Parquet read-back
- Row-count validation
- Data-content validation

The goal is to verify that Spark can successfully write to and
read from Amazon S3 before executing the full ETL pipeline.

Usage
-----
From the project root:

    $env:PYTHONPATH="src"

    python scripts/test_s3_write.py
"""

from sqlserver_to_s3.config import load_config
from sqlserver_to_s3.spark_session import create_spark_session


def main() -> None:
    """
    Execute a small end-to-end S3 connectivity test.

    A tiny DataFrame is written to Amazon S3 as Parquet,
    read back, and validated.

    Raises
    ------
    RuntimeError
        If the number of rows or the data read back from S3
        does not match the expected results.
    """

    # ---------------------------------------------------------
    # Load project configuration.
    # ---------------------------------------------------------
    config = load_config("configs/dev.yaml")

    spark_config = config["spark"]
    aws_config = config["aws"]

    # ---------------------------------------------------------
    # Create the Spark session.
    # ---------------------------------------------------------
    spark = create_spark_session(
        app_name="S3 Connectivity Test",
        master=spark_config["master"],
        jdbc_driver=spark_config["jdbc_driver"],
        hadoop_aws_package=spark_config["hadoop_aws_package"],
        aws_profile=aws_config["profile"],
        aws_region=aws_config["region"],
    )

    # ---------------------------------------------------------
    # Create a temporary S3 location for the smoke test.
    # ---------------------------------------------------------
    test_path = (
        config["output"]["s3_parquet_path"].rstrip("/")
        + "/_smoke_test"
    )

    try:
        print("=" * 60)
        print("Creating test DataFrame...")
        print("=" * 60)

        # ---------------------------------------------------------
        # Define the expected test data.
        # ---------------------------------------------------------
        test_rows = [
            (1, "Alice"),
            (2, "Bob"),
            (3, "Charlie"),
        ]

        expected_data = set(test_rows)
        expected_row_count = len(test_rows)

        # ---------------------------------------------------------
        # Create a very small DataFrame.
        # ---------------------------------------------------------
        source_df = spark.createDataFrame(
            test_rows,
            ["id", "name"],
        )

        print(f"Writing test data to:\n{test_path}")

        # ---------------------------------------------------------
        # Write the DataFrame to Amazon S3.
        # ---------------------------------------------------------
        (
            source_df.write
            .mode("overwrite")
            .option("compression", "snappy")
            .parquet(test_path)
        )

        print("Reading data back from Amazon S3...")

        # ---------------------------------------------------------
        # Read the data back.
        # ---------------------------------------------------------
        loaded_df = spark.read.parquet(test_path)

        # ---------------------------------------------------------
        # Display the data and schema read back from S3.
        #
        # orderBy() produces consistent display order because
        # Spark DataFrames are unordered by default.
        # ---------------------------------------------------------
        loaded_df.orderBy("id").show(truncate=False)

        print("\nSchema:")
        loaded_df.printSchema()

        # ---------------------------------------------------------
        # Collect the tiny smoke-test dataset once.
        #
        # collect() is appropriate here because this test contains
        # only three rows. It should not be used this way for the
        # full production dataset.
        # ---------------------------------------------------------
        loaded_rows = loaded_df.collect()

        actual_data = {
            (row["id"], row["name"])
            for row in loaded_rows
        }

        actual_row_count = len(loaded_rows)

        # ---------------------------------------------------------
        # Validate the row count.
        # ---------------------------------------------------------
        if actual_row_count != expected_row_count:
            raise RuntimeError(
                "S3 row-count validation failed. "
                f"Expected {expected_row_count} rows, "
                f"but read {actual_row_count}."
            )

        # ---------------------------------------------------------
        # Validate the actual data values.
        # ---------------------------------------------------------
        if actual_data != expected_data:
            missing_rows = expected_data - actual_data
            unexpected_rows = actual_data - expected_data

            raise RuntimeError(
                "S3 data-content validation failed. "
                f"Missing rows: {missing_rows or 'None'}. "
                f"Unexpected rows: {unexpected_rows or 'None'}."
            )

        print("=" * 60)
        print("S3 connectivity test completed successfully.")
        print("=" * 60)
        print(f"S3 Location : {test_path}")
        print(f"Rows Written: {expected_row_count}")
        print(f"Rows Read   : {actual_row_count}")
        print("Data Match  : Yes")
        print("=" * 60)

    finally:
        print("Stopping Spark session...")
        spark.stop()


if __name__ == "__main__":
    main()


# =====================================================================
# Interview Notes
# =====================================================================
#
# Question:
#
# Why create a separate S3 connectivity test?
#
# Suggested Answer:
#
# Writing ten million records directly to Amazon S3 introduces
# many possible failure points:
#
# • Invalid AWS credentials
# • Missing Hadoop AWS connector
# • Incorrect IAM permissions
# • Bucket policy issues
# • Incorrect S3A configuration
# • Network connectivity problems
#
# Instead of discovering these issues after a long ETL run,
# I created a small smoke test that validates the complete
# Spark → S3 → Spark workflow using only three records.
#
# The test validates both the number of records and their
# contents. This confirms that the data was not only written
# and read successfully, but also preserved correctly.
#
# Once the smoke test succeeds, I know the infrastructure is
# configured correctly and can safely execute the production
# pipeline.
#
# This is a common DevOps and Data Engineering practice because
# it reduces debugging time and isolates infrastructure issues
# from ETL logic.
#
# =====================================================================
