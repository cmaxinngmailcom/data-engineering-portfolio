# ============================================================
# TEST SPARK SESSION MODULE (test_spark_session.py)
# ============================================================
# PURPOSE:
# Test the Spark Session module.
#
# FIRST GOAL:
# Verify that spark_session.py correctly creates
# a reusable SparkSession.
#
# WHAT IS TESTED:
# - SparkSession creation
# - Application name
# - Spark master
# - Python interpreter configuration
# - Simple DataFrame creation
# - DataFrame operations
#
# WHY THIS TEST?
#
# SparkSession is the entry point of every PySpark ETL
# application. If Spark cannot start, none of the ETL
# pipeline can execute.
#
# ============================================================

from pathlib import Path

from pyspark.sql import SparkSession

from sqlserver_to_s3.config import load_config


# ============================================================
# CONFIG FILE
# ============================================================

CONFIG_FILE = (
    Path(__file__).resolve().parents[1]
    / "configs"
    / "dev.yaml"
)


# ============================================================
# TEST: CREATE SPARK SESSION
# ============================================================

def test_create_spark_session(
    spark: SparkSession,
) -> None:

    assert isinstance(spark, SparkSession)


# ============================================================
# TEST: APPLICATION NAME
# ============================================================

def test_spark_app_name(
    spark: SparkSession,
) -> None:

    assert spark.sparkContext.appName == "pytest-spark-session"


# ============================================================
# TEST: SPARK MASTER
# ============================================================

def test_spark_master(
    spark: SparkSession,
) -> None:

    cfg = load_config(CONFIG_FILE)

    assert spark.sparkContext.master == cfg["spark"]["master"]


# ============================================================
# TEST: PYTHON INTERPRETER CONFIGURATION
# ============================================================

def test_python_interpreter_configuration(
    spark: SparkSession,
) -> None:

    spark_conf = spark.sparkContext.getConf()

    python_driver = spark_conf.get(
        "spark.pyspark.driver.python",
        None,
    )

    python_worker = spark_conf.get(
        "spark.pyspark.python",
        None,
    )

    # These settings may be absent when Spark uses the active
    # virtual environment automatically. If they are configured,
    # confirm that they contain a Python executable.
    if python_driver is not None:
        assert "python" in python_driver.lower()

    if python_worker is not None:
        assert "python" in python_worker.lower()


# ============================================================
# TEST: CREATE DATAFRAME
# ============================================================

def test_create_dataframe(
    spark: SparkSession,
) -> None:

    df = spark.createDataFrame(
        [
            (1, "Alice"),
            (2, "Bob"),
            (3, "Charlie"),
        ],
        ["id", "name"],
    )

    assert df.count() == 3


# ============================================================
# TEST: DATAFRAME COLUMNS
# ============================================================

def test_dataframe_columns(
    spark: SparkSession,
) -> None:

    df = spark.createDataFrame(
        [
            (1, "Alice"),
        ],
        ["id", "name"],
    )

    assert df.columns == ["id", "name"]


# ============================================================
# TEST: SPARK LOG LEVEL
# ============================================================

def test_spark_log_level(
    spark: SparkSession,
) -> None:

    # Spark does not expose a dependable public Python method
    # for retrieving the current log level.
    #
    # This test verifies that the Spark configuration exists
    # and that setting the log level completes successfully.
    spark.sparkContext.setLogLevel("WARN")

    assert spark.sparkContext.getConf() is not None


# ============================================================
# INTERVIEW QUESTION & ANSWER
# ============================================================
#
# Q:
# Why unit test SparkSession?
#
# A:
#
# SparkSession is the entry point for every PySpark
# application.
#
# Testing it verifies that:
#
# • Spark starts correctly
# • Configuration is applied
# • DataFrames can be created
# • Spark operations execute successfully
#
# Detecting Spark configuration problems early prevents
# failures later during extraction, transformation,
# and loading.
#
# ============================================================
