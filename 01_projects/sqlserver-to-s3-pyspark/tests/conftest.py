# ============================================================
# PYTEST SHARED FIXTURES (conftest.py)
# ============================================================
# PURPOSE:
# Provides reusable pytest fixtures for the test suite.
#
# The spark() fixture creates one SparkSession that can be
# reused across tests.
# ============================================================

from collections.abc import Generator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from sqlserver_to_s3.config import load_config
from sqlserver_to_s3.spark_session import create_spark_session


CONFIG_FILE = (
    Path(__file__).resolve().parents[1]
    / "configs"
    / "dev.yaml"
)


@pytest.fixture(scope="session")
def spark() -> Generator[SparkSession, None, None]:
    """
    Create one reusable SparkSession for the test suite.

    The session is created once before the tests run and
    stopped after all tests using the fixture are complete.
    """

    cfg = load_config(CONFIG_FILE)

    spark_session = create_spark_session(
        app_name="pytest-spark-session",
        master=cfg["spark"]["master"],
        jdbc_driver=cfg["spark"]["jdbc_driver"],
        hadoop_aws_package=cfg["spark"]["hadoop_aws_package"],
        aws_profile=cfg["aws"]["profile"],
        aws_region=cfg["aws"]["region"],
    )

    try:
        yield spark_session
    finally:
        spark_session.stop()