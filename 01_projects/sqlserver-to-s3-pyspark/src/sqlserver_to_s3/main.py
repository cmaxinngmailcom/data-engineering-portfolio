"""
main.py

Main orchestration file for the SQL Server to Amazon S3
PySpark ETL pipeline.

This module coordinates the complete ETL workflow:

1. Load configuration
2. Create the Spark session
3. Extract data from SQL Server
4. Transform the Spark DataFrame
5. Load partitioned Parquet output
6. Stop the Spark session

The configured output target determines whether load.py writes
to the local filesystem or directly to Amazon S3 using S3A.
"""

from sqlserver_to_s3.config import load_config
from sqlserver_to_s3.extract import extract_data
from sqlserver_to_s3.load import load_data
from sqlserver_to_s3.logger import get_logger
from sqlserver_to_s3.spark_session import create_spark_session
from sqlserver_to_s3.transform import transform_data


# Create one reusable application logger.
logger = get_logger()


def main() -> None:
    """
    Run the complete SQL Server to Amazon S3 ETL pipeline.

    The function orchestrates the pipeline while delegating
    extraction, transformation, loading, configuration, logging,
    and Spark setup to their respective modules.
    """

    # Spark starts as None so the finally block can determine
    # whether a session was successfully created.
    spark = None

    try:
        logger.info("=" * 60)
        logger.info("Starting SQL Server to Amazon S3 PySpark Pipeline")
        logger.info("=" * 60)

        # -----------------------------------------------------
        # Step 1: Load configuration.
        #
        # dev.yaml contains Spark, SQL Server, AWS, and output
        # settings. Keeping these values outside the Python code
        # makes the pipeline portable across environments.
        # -----------------------------------------------------
        config = load_config("configs/dev.yaml")

        # -----------------------------------------------------
        # Step 2: Read the Spark and AWS configuration sections.
        #
        # Spark settings include:
        # - Application name
        # - Local execution mode
        # - SQL Server JDBC driver
        # - Hadoop AWS package
        #
        # AWS settings include:
        # - Named AWS CLI profile
        # - AWS region
        # -----------------------------------------------------
        spark_config = config["spark"]
        aws_config = config["aws"]

        # -----------------------------------------------------
        # Step 3: Create the Spark session.
        #
        # The Spark session is configured with:
        # - Microsoft SQL Server JDBC driver
        # - Hadoop S3A connector
        # - AWS named-profile credential provider
        # - AWS bucket region
        #
        # AWS access keys are not passed directly to the code.
        # Spark reads credentials from the configured local
        # AWS CLI profile.
        # -----------------------------------------------------
        spark = create_spark_session(
            app_name=spark_config["app_name"],
            master=spark_config["master"],
            jdbc_driver=spark_config["jdbc_driver"],
            hadoop_aws_package=spark_config["hadoop_aws_package"],
            aws_profile=aws_config["profile"],
            aws_region=aws_config["region"],
        )

        logger.info("Spark session created successfully.")
        logger.info("Spark version: %s", spark.version)
        logger.info(
            "Spark application name: %s",
            spark.sparkContext.appName,
        )

        # -----------------------------------------------------
        # Step 4: Extract data from SQL Server.
        #
        # extract_data() calls the SQL Server JDBC reader and
        # returns the source table as a Spark DataFrame.
        # -----------------------------------------------------
        source_df = extract_data(
            spark=spark,
            config=config,
        )

        # printSchema() writes the schema directly to the
        # console rather than returning a string.
        logger.info("Source DataFrame schema:")
        source_df.printSchema()

        # Display a small sample for development validation.
        #
        # This should remain limited because displaying many
        # records requires Spark to collect data for output.
        logger.info("Source sample records:")
        source_df.show(
            n=10,
            truncate=False,
        )

        # -----------------------------------------------------
        # Step 5: Transform the data.
        #
        # transform_data() applies cleansing and standardization
        # logic without changing the extraction or loading code.
        # -----------------------------------------------------
        transformed_df = transform_data(source_df)

        # --------------------------------------------------
        # PHASE 2 - PRE-LOAD VALIDATION
        # --------------------------------------------------

        logger.info("Starting pre-load validation.")

        # Safeguard 1 - Protect Phase 1 output.
        expected_path = (
            "s3a://cmaxinn-datalake/"
            "sqlserver-to-s3-pyspark/"
            "processed/athletes_partitioned"
        )

        output_path = config["output"]["s3_parquet_path"].rstrip("/")

        if (
            config["output"]["target"] != "s3"
            or output_path != expected_path
        ):
            raise ValueError(
                f"Unexpected output destination: {output_path}"
            )

        logger.info("Phase 2 destination verified.")

        # Safeguard 2 - Validate transformed row count.
        expected_count = 10_153_780

        transformed_df = transformed_df.persist()

        actual_count = transformed_df.count()

        logger.info(
            "Transformed record count: %s",
            f"{actual_count:,}"
        )

        if actual_count != expected_count:
            raise ValueError(
                f"Record count mismatch. "
                f"Expected {expected_count:,}, "
                f"received {actual_count:,}."
            )

        logger.info("Pre-load validation passed.")

        # -----------------------------------------------------
        # Step 6: Load the transformed data.
        #
        # load_data() reads output.target from dev.yaml.
        #
        # target: local
        #     Writes to the local Parquet directory.
        #
        # target: s3
        #     Writes directly to the configured s3a:// path.
        # -----------------------------------------------------
        load_data(
            dataframe=transformed_df,
            config=config,
        )
        transformed_df.unpersist()
        logger.info("=" * 60)
        logger.info("Pipeline completed successfully.")
        logger.info("=" * 60)

    except Exception:
        # logger.exception() includes both the error message
        # and the complete Python stack trace.
        logger.exception("Pipeline failed.")
        raise

    finally:
        # -----------------------------------------------------
        # Always stop Spark.
        #
        # This releases the Spark context, Java processes,
        # memory, and local resources even when the pipeline
        # raises an exception.
        # -----------------------------------------------------
        if spark is not None:
            spark.stop()
            logger.info("Spark stopped successfully.")


if __name__ == "__main__":
    main()


# =====================================================================
# Interview Notes
# =====================================================================
#
# Question:
#
# Why did you keep main.py focused on orchestration?
#
# Suggested Answer:
#
# main.py coordinates the execution flow but does not contain
# the detailed business or infrastructure logic.
#
# The responsibilities are separated into dedicated modules:
#
# config.py
#     Loads environment-specific configuration.
#
# spark_session.py
#     Creates and configures the Spark session.
#
# extract.py
#     Coordinates data extraction.
#
# sqlserver_reader.py
#     Implements SQL Server JDBC connectivity.
#
# transform.py
#     Applies data-cleansing and transformation rules.
#
# load.py
#     Writes the transformed data to local Parquet or Amazon S3.
#
# logger.py
#     Provides centralized logging.
#
# This modular design improves:
#
# - Readability
# - Maintainability
# - Testability
# - Reusability
# - Extensibility
#
# For example, the output target can change from local Parquet
# to Amazon S3 through configuration without rewriting main.py.
#
# The same design also supports adding other source systems or
# cloud destinations while keeping the orchestration flow stable.
#
# =====================================================================