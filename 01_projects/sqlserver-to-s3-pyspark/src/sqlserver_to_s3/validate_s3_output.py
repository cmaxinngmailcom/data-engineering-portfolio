"""
validate_s3_output.py

Phase 2 - SQL Server to S3 partitioned Parquet validation.
"""

import argparse
from datetime import date, timedelta

from sqlserver_to_s3.config import load_config


# ----------------------------------------------------------
# Verified SQL Server source statistics
# ----------------------------------------------------------

EXPECTED_ROW_COUNT = 10_153_780
EXPECTED_PARTITIONS = 70
EXPECTED_ROWS_PER_DAY = 145_054

START_DATE = date(2024, 1, 1)
END_DATE = date(2024, 3, 10)


def validate_partitions(df):

    from pyspark.sql import functions as F

    # Verify required columns.
    required_columns = {"load_date", "datekey"}

    missing_columns = required_columns - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    # Generate expected daily partitions.
    expected = {
        (START_DATE + timedelta(days=i)).strftime("%Y%m%d"):
        EXPECTED_ROWS_PER_DAY
        for i in range((END_DATE - START_DATE).days + 1)
    }

    # Verify physical partition folders.
    actual_folders = {
        path.split("/")[-2]
        for path in df.inputFiles()
    }

    expected_folders = {
        f"datekey={key}" for key in expected
    }

    # Normalize datekey for comparison.
    key = F.col("datekey").cast("string")

    source_date = F.date_format(
        F.col("load_date"),
        "yyyyMMdd"
    )

    # Aggregate daily record counts and date errors.
    stats = df.groupBy(
        key.alias("day")
    ).agg(
        F.count("*").alias("row_count"),

        F.count(
            F.when(
                key.isNull()
                | source_date.isNull()
                | (key != source_date),
                1
            )
        ).alias("invalid_dates")

    ).collect()

    counts = {
        row.day: row.row_count
        for row in stats
    }

    total_rows = sum(counts.values())

    invalid_dates = sum(
        row.invalid_dates for row in stats
    )

    actual_dates = set(counts) - {None}

    missing_dates = set(expected) - actual_dates

    unexpected_dates = actual_dates - set(expected)

    invalid_counts = {
        key: value
        for key, value in counts.items()
        if value != EXPECTED_ROWS_PER_DAY
    }

    # Define validation checks.
    checks = {
        "Total record count":
            total_rows == EXPECTED_ROW_COUNT,

        "Total daily partitions":
            len(actual_dates) == EXPECTED_PARTITIONS,

        "Records per partition":
            counts == expected,

        "No missing dates":
            not missing_dates,

        "No unexpected dates":
            not unexpected_dates,

        "Valid datekeys and load dates":
            invalid_dates == 0,

        "Physical partition folders":
            actual_folders == expected_folders,
    }

    # Print validation report.
    print("=" * 60)
    print("PHASE 2 - S3 VALIDATION SUMMARY")
    print("=" * 60)

    print(f"Expected records : {EXPECTED_ROW_COUNT:,}")
    print(f"Actual records   : {total_rows:,}")
    print(f"Daily partitions : {len(actual_dates)}")
    print(f"Physical folders : {len(actual_folders)}")
    print(f"Invalid dates    : {invalid_dates}")
    print(f"Missing dates    : {sorted(missing_dates)}")
    print(f"Unexpected dates : {sorted(unexpected_dates)}")
    print(f"Invalid counts   : {invalid_counts}")

    print("-" * 60)

    for name, passed in checks.items():
        status = "PASS" if passed else "FAIL"
        print(f"{name:<35} {status}")

    print("=" * 60)

    if not all(checks.values()):
        raise RuntimeError(
            "PHASE 2 S3 VALIDATION FAILED"
        )

    print("PHASE 2 S3 VALIDATION PASSED")


def main():

    # Process command-line arguments.
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify configuration without starting Spark."
    )

    args = parser.parse_args()

    # Load configuration.
    config = load_config("configs/dev.yaml")

    output = config["output"]
    aws = config["aws"]

    s3_path = output["s3_parquet_path"].rstrip("/")

    expected_path = (
        f"s3a://{aws['bucket_name']}/"
        "sqlserver-to-s3-pyspark/"
        "processed/athletes_partitioned"
    )

    print("=" * 60)
    print("PHASE 2 - CONFIGURATION CHECK")
    print("=" * 60)

    print(f"Target      : {output['target']}")
    print(f"S3 Path     : {s3_path}")
    print(f"AWS Profile : {aws['profile']}")
    print(f"AWS Region  : {aws['region']}")

    if output["target"] != "s3":
        raise ValueError("Output target must be s3.")

    if s3_path != expected_path:
        raise ValueError(
            "Unexpected Phase 2 destination."
        )

    # Exit before starting Spark in check mode.
    if args.check:
        print("CONFIG OK")
        return

    # Start Spark only for actual S3 validation.
    from sqlserver_to_s3.spark_session import (
        create_spark_session
    )

    spark_config = config["spark"]

    spark = create_spark_session(
        app_name="Phase 2 S3 Validation",
        master=spark_config["master"],
        jdbc_driver=spark_config["jdbc_driver"],
        hadoop_aws_package=spark_config["hadoop_aws_package"],
        aws_profile=aws["profile"],
        aws_region=aws["region"],
    )

    try:
        print("Reading partitioned Parquet from S3...")

        df = spark.read.parquet(s3_path)

        validate_partitions(df)

    finally:
        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()