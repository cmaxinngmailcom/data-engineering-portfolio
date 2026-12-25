"""
spark_session.py

Creates and returns a reusable Apache Spark session.

This module centralizes Spark configuration so the rest of the
ETL application can request a configured SparkSession without
duplicating setup code.

The session supports:

- Local PySpark execution on Windows
- Microsoft SQL Server JDBC connectivity
- Amazon S3 access through Hadoop S3A
- AWS named-profile authentication
- Disk-buffered S3 multipart uploads

No AWS access key or secret key is stored in this file.
"""

import os
import sys
from pathlib import Path

# ---------------------------------------------------------------------
# Configure the Python interpreter before importing PySpark.
#
# On Windows, Spark may search for an executable named "python3".
# Windows normally provides python.exe instead. sys.executable points
# to the exact Python interpreter running this application, including
# the interpreter inside the active virtual environment.
# ---------------------------------------------------------------------
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession  # noqa: E402


def create_spark_session(
    app_name: str,
    master: str,
    jdbc_driver: str,
    hadoop_aws_package: str,
    aws_profile: str,
    aws_region: str,
) -> SparkSession:
    """
    Create and return a reusable SparkSession.

    Parameters
    ----------
    app_name : str
        Application name displayed in the Spark UI and Spark logs.

    master : str
        Spark execution mode.

        Example:
            local[*]

        local[*] runs Spark locally and allows it to use all
        available logical CPU cores.

    jdbc_driver : str
        Local path to the Microsoft SQL Server JDBC JAR.

        Example:
            jars/mssql-jdbc-13.4.0.jre11.jar

    hadoop_aws_package : str
        Maven coordinate for the Hadoop AWS S3A connector.

        The package version must match the Hadoop runtime version.

        Example:
            org.apache.hadoop:hadoop-aws:3.4.2

    aws_profile : str
        AWS CLI named profile used to obtain local credentials.

        Example:
            data-engineering

    aws_region : str
        AWS Region containing the destination S3 bucket.

        Example:
            us-east-1

    Returns
    -------
    SparkSession
        Configured SparkSession supporting SQL Server JDBC reads
        and Amazon S3A reads and writes.

    Raises
    ------
    FileNotFoundError
        If the configured SQL Server JDBC JAR does not exist.

    ValueError
        If a required configuration value is empty.
    """

    # -----------------------------------------------------------------
    # Validate required string configuration.
    #
    # Failing early produces a clearer error than allowing Spark to
    # start and later fail with a Java classpath or AWS configuration
    # exception.
    # -----------------------------------------------------------------
    required_values = {
        "app_name": app_name,
        "master": master,
        "jdbc_driver": jdbc_driver,
        "hadoop_aws_package": hadoop_aws_package,
        "aws_profile": aws_profile,
        "aws_region": aws_region,
    }

    missing_values = [
        name
        for name, value in required_values.items()
        if not isinstance(value, str) or not value.strip()
    ]

    if missing_values:
        raise ValueError(
            "Missing or empty Spark configuration value(s): "
            + ", ".join(missing_values)
        )

    # -----------------------------------------------------------------
    # Resolve and validate the Microsoft SQL Server JDBC driver.
    #
    # Converting the relative path to an absolute path makes execution
    # more predictable and provides Spark with an explicit JAR location.
    # -----------------------------------------------------------------
    jdbc_driver_path = Path(jdbc_driver).resolve()

    if not jdbc_driver_path.is_file():
        raise FileNotFoundError(
            "SQL Server JDBC driver was not found: "
            f"{jdbc_driver_path}"
        )

    # -----------------------------------------------------------------
    # Create writable local temporary directories for Hadoop / S3A.
    #
    # S3A disk buffering requires a local directory where upload blocks
    # can be staged before being sent to Amazon S3.
    #
    # On Windows, Hadoop may otherwise try to use a Unix-style /tmp
    # location that is not writable.
    # -----------------------------------------------------------------
    project_tmp_dir = Path("tmp").resolve()
    s3a_buffer_dir = project_tmp_dir / "s3a"
    hadoop_tmp_dir = project_tmp_dir / "hadoop"

    s3a_buffer_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    hadoop_tmp_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    # -----------------------------------------------------------------
    # Create the SparkSession.
    #
    # SparkSession is the main entry point for DataFrame operations,
    # JDBC reads, transformations, and Parquet writes.
    # -----------------------------------------------------------------
    spark = (
        SparkSession.builder
        .master(master)
        .appName(app_name)

        # -------------------------------------------------------------
        # Local Spark memory settings.
        #
        # The driver runs the local Spark application.
        # The executor setting is retained so the configuration can
        # later be adapted for cluster-based execution.
        # -------------------------------------------------------------
        .config("spark.driver.memory", "8g")
        .config("spark.executor.memory", "8g")

        # -------------------------------------------------------------
        # Default number of partitions used during Spark SQL shuffle
        # operations such as joins, aggregations, and repartitioning.
        # -------------------------------------------------------------
        .config("spark.sql.shuffle.partitions", "8")

        # -------------------------------------------------------------
        # Microsoft SQL Server JDBC driver.
        #
        # Spark requires this JAR to load:
        # com.microsoft.sqlserver.jdbc.SQLServerDriver
        # -------------------------------------------------------------
        .config(
            "spark.jars",
            str(jdbc_driver_path),
        )

        # -------------------------------------------------------------
        # Hadoop AWS S3A connector.
        #
        # Spark resolves this Maven package and its compatible
        # dependencies when the session starts.
        #
        # For this project:
        # org.apache.hadoop:hadoop-aws:3.4.2
        # -------------------------------------------------------------
        .config(
            "spark.jars.packages",
            hadoop_aws_package,
        )

        # -------------------------------------------------------------
        # Register the Hadoop S3A filesystem implementation.
        #
        # Spark uses s3a:// paths rather than s3:// paths for Hadoop
        # filesystem access to Amazon S3.
        # -------------------------------------------------------------
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )

        # -------------------------------------------------------------
        # Obtain AWS credentials from a named AWS CLI profile.
        #
        # Credentials remain in the user's standard AWS credentials
        # files and are not hard-coded in Python or YAML.
        # -------------------------------------------------------------
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.auth.ProfileAWSCredentialsProvider",
        )
        .config(
            "spark.hadoop.fs.s3a.auth.profile.name",
            aws_profile,
        )

        # -------------------------------------------------------------
        # Region containing the destination S3 bucket.
        # -------------------------------------------------------------
        .config(
            "spark.hadoop.fs.s3a.endpoint.region",
            aws_region,
        )

        # -------------------------------------------------------------
        # Use disk buffering for S3 uploads.
        #
        # Disk buffering reduces JVM heap pressure because upload
        # blocks are temporarily stored on local disk rather than
        # entirely in on-heap or off-heap memory.
        # -------------------------------------------------------------
        .config(
            "spark.hadoop.fs.s3a.fast.upload.buffer",
            "disk",
        )

        # -------------------------------------------------------------
        # Writable local directory used by S3A for temporary upload
        # blocks.
        #
        # This is explicitly configured for Windows so Hadoop does not
        # fall back to an unusable Unix-style /tmp directory.
        # -------------------------------------------------------------
        .config(
            "spark.hadoop.fs.s3a.buffer.dir",
            str(s3a_buffer_dir),
        )

        # -------------------------------------------------------------
        # General writable Hadoop temporary directory.
        # -------------------------------------------------------------
        .config(
            "spark.hadoop.hadoop.tmp.dir",
            str(hadoop_tmp_dir),
        )

        # -------------------------------------------------------------
        # Create a new SparkSession or reuse the active session.
        # -------------------------------------------------------------
        .getOrCreate()
    )

    # -----------------------------------------------------------------
    # Reduce console noise during development.
    #
    # WARN displays warnings and errors while hiding most routine
    # Spark INFO messages.
    # -----------------------------------------------------------------
    spark.sparkContext.setLogLevel("WARN")

    return spark


# =====================================================================
# Interview Notes
# =====================================================================
#
# Question:
#
# Why did you create spark_session.py instead of putting all Spark
# configuration inside main.py?
#
# Suggested Answer:
#
# I separated Spark session creation into its own module to improve
# maintainability, consistency, and code reuse.
#
# Any future ETL pipeline, unit test, smoke test, or utility script can
# import create_spark_session() without duplicating Spark configuration.
#
# Centralizing the configuration also makes future changes easier,
# including:
#
# - Driver and executor memory
# - Spark partition settings
# - JDBC drivers
# - Hadoop S3A dependencies
# - AWS authentication
# - AWS Glue configuration
# - Amazon EMR configuration
#
# This follows the Single Responsibility Principle because this module
# is responsible only for constructing and configuring SparkSession.
#
#
# Question:
#
# Why are AWS access keys not stored in spark_session.py or dev.yaml?
#
# Suggested Answer:
#
# The application uses a named AWS profile stored in the user's
# standard AWS credentials files. Keeping credentials outside the
# repository reduces the risk of accidentally exposing secrets through
# GitHub, logs, screenshots, or shared configuration files.
#
#
# Question:
#
# Why use the s3a:// connector?
#
# Suggested Answer:
#
# Spark uses Hadoop's S3A filesystem connector to read and write Amazon
# S3 objects. The hadoop-aws package provides the S3A implementation and
# its AWS SDK dependencies.
#
#
# Question:
#
# Why use disk buffering for S3 uploads?
#
# Suggested Answer:
#
# Disk buffering stores multipart-upload blocks temporarily on local
# disk instead of using additional JVM heap memory. This reduces memory
# pressure during large Parquet writes, although sufficient local disk
# space must remain available.
#
# =====================================================================