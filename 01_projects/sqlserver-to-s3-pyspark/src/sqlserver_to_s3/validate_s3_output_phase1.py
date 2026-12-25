"""
validate_s3_output.py

Validates the Parquet dataset written by the SQL Server to Amazon S3
PySpark pipeline.

This script performs an independent read-back validation of the final
S3 output rather than assuming that a successful Spark write means the
dataset is complete.

The validation performs the following checks:

- Creates the same reusable SparkSession used by the ETL pipeline
- Reads the S3 Parquet dataset through Hadoop S3A
- Counts the records stored in S3
- Displays the resulting schema
- Displays sample records
- Compares the actual row count with the expected 10,000,000 rows

This provides end-to-end verification that the pipeline successfully
moved the expected dataset from SQL Server to Amazon S3.
"""

from sqlserver_to_s3.config import load_config
from sqlserver_to_s3.spark_session import create_spark_session


# ---------------------------------------------------------------------
# Expected number of records in the source SQL Server dataset.
#
# Keeping this value as a named constant makes the validation rule
# explicit and avoids placing a "magic number" inside the validation
# logic.
# ---------------------------------------------------------------------
EXPECTED_ROW_COUNT = 10_000_000


def main() -> None:
    """
    Validate the Parquet dataset written to Amazon S3.

    The function loads the development configuration, creates a
    configured SparkSession, reads the Parquet dataset from S3,
    performs a row-count validation, and displays basic information
    about the resulting DataFrame.

    Returns
    -------
    None
        Results are written to the console for manual verification.
    """

    # -----------------------------------------------------------------
    # Load project configuration.
    #
    # Using the same YAML configuration as the ETL pipeline ensures
    # that this validation script uses the same Spark, AWS, and S3
    # settings as the production pipeline execution.
    # -----------------------------------------------------------------
    config = load_config("configs/dev.yaml")

    # -----------------------------------------------------------------
    # Create the reusable SparkSession.
    #
    # We intentionally reuse create_spark_session() instead of creating
    # another SparkSession configuration here.
    #
    # This keeps AWS authentication, Hadoop S3A configuration, JDBC
    # dependencies, memory settings, and temporary-directory settings
    # centralized in spark_session.py.
    # -----------------------------------------------------------------
    spark = create_spark_session(
        app_name="Validate S3 Output",
        master=config["spark"]["master"],
        jdbc_driver=config["spark"]["jdbc_driver"],
        hadoop_aws_package=config["spark"]["hadoop_aws_package"],
        aws_profile=config["aws"]["profile"],
        aws_region=config["aws"]["region"],
    )

    try:

        # -------------------------------------------------------------
        # Retrieve the S3 Parquet destination from configuration.
        #
        # The path is intentionally read from dev.yaml rather than
        # hard-coded in this script. This prevents the ETL pipeline and
        # validation script from accidentally using different paths.
        #
        # Example:
        #
        # s3a://bucket-name/project/processed/athletes/
        # -------------------------------------------------------------
        s3_path = config["output"]["s3_parquet_path"]

        print("=" * 60)
        print("Starting Amazon S3 Output Validation")
        print("=" * 60)
        print("Reading Parquet dataset from:")
        print(s3_path)
        print("=" * 60)

        # -------------------------------------------------------------
        # Read the Parquet dataset directly from Amazon S3.
        #
        # Spark uses the Hadoop S3A connector to access the objects.
        #
        # This is important because we are validating the data that
        # actually exists in S3 rather than validating the original
        # SQL Server DataFrame that was used during the ETL run.
        # -------------------------------------------------------------
        df = spark.read.parquet(s3_path)

        print("S3 Parquet dataset successfully loaded into Spark.")

        # -------------------------------------------------------------
        # Count all records stored in the S3 Parquet dataset.
        #
        # Spark transformations are evaluated lazily. Calling count()
        # is an action, which causes Spark to actually read the Parquet
        # files and execute the required work across the dataset.
        # -------------------------------------------------------------
        print()
        print("Counting records in S3...")

        row_count = df.count()

        # -------------------------------------------------------------
        # Display high-level validation results.
        #
        # The comma formatting makes large row counts easier to read.
        # -------------------------------------------------------------
        print()
        print("=" * 60)
        print("S3 VALIDATION RESULTS")
        print("=" * 60)
        print(f"Expected row count : {EXPECTED_ROW_COUNT:,}")
        print(f"Actual row count   : {row_count:,}")
        print(f"Number of columns  : {len(df.columns)}")
        print("=" * 60)

        # -------------------------------------------------------------
        # Display the schema read from the Parquet dataset.
        #
        # Parquet stores schema information with the data. Reading the
        # schema back helps confirm that column names and data types
        # survived the SQL Server -> Spark -> Parquet -> S3 process.
        # -------------------------------------------------------------
        print()
        print("S3 DataFrame Schema:")
        print("-" * 60)

        df.printSchema()

        # -------------------------------------------------------------
        # Display a small sample from the S3 dataset.
        #
        # This provides a simple visual inspection of the final data
        # without attempting to print millions of records.
        # -------------------------------------------------------------
        print()
        print("Sample Records From S3:")
        print("-" * 60)

        df.show(10, truncate=False)

        # -------------------------------------------------------------
        # Compare the actual S3 row count with the expected source
        # row count.
        #
        # A matching count provides a basic completeness check for
        # this portfolio pipeline.
        # -------------------------------------------------------------
        print()
        print("=" * 60)

        if row_count == EXPECTED_ROW_COUNT:
            print("VALIDATION PASSED")
            print("=" * 60)
            print(
                "The Amazon S3 Parquet dataset contains the expected "
                f"{EXPECTED_ROW_COUNT:,} records."
            )
            print()
            print("SQL Server -> PySpark -> Parquet -> Amazon S3")
            print("end-to-end row-count validation was successful.")

        else:
            print("VALIDATION FAILED")
            print("=" * 60)
            print(f"Expected rows : {EXPECTED_ROW_COUNT:,}")
            print(f"Actual rows   : {row_count:,}")
            print(f"Difference    : {row_count - EXPECTED_ROW_COUNT:,}")
            print()
            print(
                "The S3 dataset does not contain the expected number "
                "of records."
            )

        print("=" * 60)

    finally:

        # -------------------------------------------------------------
        # Always stop Spark.
        #
        # The finally block ensures that Spark resources are released
        # even if the S3 read or validation operation raises an
        # exception.
        # -------------------------------------------------------------
        spark.stop()

        print()
        print("Spark session stopped.")


if __name__ == "__main__":

    # -----------------------------------------------------------------
    # Execute the validation only when this file is run directly.
    #
    # This allows the module to be imported by future tests or utility
    # scripts without automatically starting Spark.
    # -----------------------------------------------------------------
    main()


# =====================================================================
# Interview Notes
# =====================================================================
#
# Question:
#
# Why did you create a separate S3 validation script?
#
# Suggested Answer:
#
# I wanted the pipeline output to be independently verifiable.
#
# A successful Spark write tells me that the write operation completed,
# but I also wanted to read the persisted dataset back from Amazon S3
# and verify the result.
#
# The validation script provides a separate read-back check against the
# final persisted Parquet dataset.
#
#
# Question:
#
# Why read the data back from S3 instead of validating the DataFrame
# before writing it?
#
# Suggested Answer:
#
# Validating the DataFrame before the write only validates the data in
# Spark memory or the Spark execution plan.
#
# Reading the Parquet files back from S3 validates the final persisted
# output. This gives me stronger end-to-end verification of the
# pipeline:
#
# SQL Server
#     ->
# PySpark extraction
#     ->
# transformation
#     ->
# Parquet serialization
#     ->
# Amazon S3
#     ->
# PySpark read-back validation
#
#
# Question:
#
# Why use df.count()?
#
# Suggested Answer:
#
# Spark uses lazy evaluation. Reading a DataFrame defines a logical
# execution plan, but Spark does not necessarily process the complete
# dataset immediately.
#
# count() is a Spark action. It forces Spark to execute the read and
# calculate the number of records across the Parquet dataset.
#
# For this project, I compare that result with the known expected source
# count of 10,000,000 records.
#
#
# Question:
#
# Is matching the row count enough to prove that the data is completely
# correct?
#
# Suggested Answer:
#
# No. Row-count reconciliation is an important completeness check, but
# it does not prove that every individual value is correct.
#
# A production-grade validation framework could also include:
#
# - Source-to-target row-count reconciliation
# - Null checks
# - Duplicate checks
# - Primary-key uniqueness checks
# - Schema validation
# - Data-type validation
# - Min/max comparisons
# - Aggregate comparisons
# - Hash or checksum comparisons
# - Business-rule validation
#
#
# Question:
#
# Why is the S3 path read from dev.yaml instead of hard-coded?
#
# Suggested Answer:
#
# Configuration should be separated from application logic.
#
# Reading the destination from dev.yaml allows the S3 location to change
# between environments without requiring a Python code change.
#
# It also ensures that the ETL pipeline and validation script use the
# same configured destination.
#
#
# Question:
#
# Why reuse create_spark_session()?
#
# Suggested Answer:
#
# I centralized Spark configuration in spark_session.py so every
# component uses consistent Spark, Hadoop, AWS, and S3A settings.
#
# Reusing the function avoids duplicating configuration and makes future
# changes easier to maintain.
#
#
# Question:
#
# Why use a try/finally block?
#
# Suggested Answer:
#
# Spark creates JVM and local resources that should be released when
# processing finishes.
#
# Using finally ensures spark.stop() executes even when an exception
# occurs during the S3 read or validation process.
#
#
# Question:
#
# Why use Parquet for the S3 output?
#
# Suggested Answer:
#
# Parquet is a columnar storage format commonly used in data engineering
# and analytics workloads.
#
# It provides benefits such as:
#
# - Columnar storage
# - Compression
# - Schema preservation
# - Efficient analytical reads
# - Predicate pushdown support
# - Compatibility with Spark and many cloud analytics services
#
#
# Question:
#
# What does this validation demonstrate about the overall project?
#
# Suggested Answer:
#
# It demonstrates that I did not stop at simply moving data.
#
# I built an end-to-end pipeline that extracts data from SQL Server,
# processes it with PySpark, writes Parquet to Amazon S3, and then
# independently reads the persisted data back to verify the expected
# result.
#
# This demonstrates ETL development, Spark processing, cloud storage
# integration, configuration management, and data-quality validation.
#
# =====================================================================