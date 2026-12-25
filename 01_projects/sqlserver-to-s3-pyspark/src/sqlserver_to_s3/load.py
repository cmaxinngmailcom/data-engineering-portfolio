"""
load.py

Load the transformed Spark DataFrame into the configured destination.

Supported Targets
-----------------
- Local Parquet files
- Amazon S3 Parquet files through the Hadoop S3A connector

Future Targets
--------------
- AWS Glue Catalog
- Amazon Redshift
- Delta Lake
- Apache Iceberg

This module is responsible only for loading data.
No extraction or transformation logic is performed here.
"""

from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame

from pyspark.sql import functions as F


def load_data(
    dataframe: DataFrame,
    config: dict[str, Any],
) -> None:
    """
    Write a transformed Spark DataFrame to Parquet.

    The output destination is selected from the ``output.target``
    configuration value.

    Supported values are:

    - ``local``: Write to a local filesystem path.
    - ``s3``: Write to an Amazon S3 ``s3a://`` path.

    Parameters
    ----------
    dataframe : DataFrame
        Transformed Spark DataFrame to write.

    config : dict[str, Any]
        Project configuration loaded from the YAML configuration file.

    Raises
    ------
    ValueError
        If the configured output target is unsupported.
    """

    print("=" * 60)
    print("Starting Load Phase...")
    print("=" * 60)

    # ---------------------------------------------------------
    # Select the configured output destination.
    # ---------------------------------------------------------
    output_config = config["output"]
    target = output_config.get("target", "local").lower()

    if target == "local":
        output_path = output_config["local_parquet_path"]

        # Create the local parent directory.
        Path(output_path).parent.mkdir(
            parents=True,
            exist_ok=True,
        )

    elif target == "s3":
        output_path = output_config["s3_parquet_path"]

    else:
        raise ValueError(
            f"Unsupported output target: {target}. "
            "Expected 'local' or 's3'."
        )

    print(f"Output target: {target}")
    print(f"Writing Parquet files to:\n{output_path}")

    # ============================================================
    # VALIDATE AND CREATE S3 PARTITION KEY
    # ============================================================

    # Ensure the source DataFrame contains the required date.
    # 1. Verify load_date exists.
    if "load_date" not in dataframe.columns:
        raise ValueError(
            "Partition column 'load_date' is missing from the DataFrame."
        )

    # Ensure no records have a missing load date.
    # 2. Verify load_date contains no NULL values.
    if dataframe.filter(F.col("load_date").isNull()).limit(1).count() > 0:
        raise ValueError(
            "Cannot create datekey: load_date contains NULL values."
        )

    # Convert 2024-01-01 into 20240101.
    # 3. Convert load_date into datekey.
    dataframe = dataframe.withColumn(
        "datekey",
        F.date_format(F.col("load_date"), "yyyyMMdd")
    )

    # 4. Verify the generated datekey contains no NULL values.
    # ---------------------------------------------------------
    # Validate the generated partition key.
    # ---------------------------------------------------------
    if dataframe.filter(F.col("datekey").isNull()).limit(1).count() > 0:
        raise ValueError(
            "Cannot write partitioned Parquet: "
            "one or more datekey values are NULL."
        )

    # ---------------------------------------------------------
    # Reduce the number of output Parquet files.
    #
    # coalesce(4) creates up to four output partitions without
    # performing a full shuffle.
    # ---------------------------------------------------------

    # Reduce Spark execution partitions.
    output_dataframe = dataframe.coalesce(4)

    # ---------------------------------------------------------
    # Write the DataFrame as Parquet.
    #
    # overwrite
    #     Replace previous output during development.
    #
    # snappy
    #     Compress the Parquet files using Snappy.
    #   WRITE DAILY PARTITIONED PARQUET
    # ---------------------------------------------------------
    # Write Parquet using datekey as the physical partition.

    (
        output_dataframe.write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("datekey")
        .parquet(output_path)
    )


    print("Parquet files successfully created.")

    print("=" * 60)
    print("Load Phase Completed Successfully")
    print("=" * 60)


# =====================================================================
# Interview Notes
# =====================================================================
#
# Question:
#
# Why did you create load.py instead of writing the DataFrame
# directly inside main.py?
#
# Suggested Answer:
#
# I wanted the ETL pipeline to follow a modular architecture in
# which each phase has a single responsibility.
#
# load.py is responsible only for writing transformed data to
# the configured destination.
#
# The same load_data() function currently supports both local
# Parquet storage and Amazon S3 storage through the S3A connector.
#
# Future destinations could include:
#
# - AWS Glue Catalog
# - Amazon Redshift
# - Azure Data Lake
# - Google Cloud Storage
# - Delta Lake
# - Apache Iceberg
# - Snowflake
#
# The extraction and transformation components would not need
# to change when a new destination is introduced.
#
# This improves maintainability, extensibility, testability,
# and follows the Single Responsibility Principle.
#
# =====================================================================