"""Independent daily reconciliation. Reads SQL Server and S3 without updating either."""
import argparse
from datetime import date
from functools import reduce
from operator import or_
from pathlib import Path
from tempfile import TemporaryDirectory

from .incremental_extract import extract_day
from .incremental_load import daily_key, inspect_day

REQUIRED = ("athlete_sk", "athlete_hash_key", "athlete_id", "batch_id",
            "source_system", "load_timestamp", "load_date", "load_year",
            "load_month", "load_day")
KEYS = ("athlete_id", "athlete_sk", "athlete_hash_key")


def profile(df, day):
    from pyspark.sql import functions as F
    missing = reduce(or_, (F.col(c).isNull() for c in REQUIRED))
    wrong = ((F.col("load_date") != day) | (F.col("load_year") != day.year)
             | (F.col("load_month") != day.month) | (F.col("load_day") != day.day))
    return df.agg(
        F.count("*").alias("rows"),
        *(F.countDistinct(c).alias(c) for c in KEYS),
        F.count(F.when(missing, 1)).alias("null_rows"),
        F.count(F.when(wrong, 1)).alias("wrong_date"),
        F.countDistinct("batch_id").alias("batches"),
        F.min("batch_id").alias("batch")
    ).first().asDict()


def check(stats, expected):
    errors = []
    for label, s in stats.items():
        if s["rows"] != expected:
            errors.append(f"{label} rows={s['rows']} expected={expected}")
        for key in KEYS:
            if s[key] != s["rows"]:
                errors.append(f"{label} duplicate or null {key}")
        for key in ("null_rows", "wrong_date"):
            if s[key]:
                errors.append(f"{label} {key}={s[key]}")
        if s["batches"] != 1:
            errors.append(f"{label} batches={s['batches']}")
    if stats["SQL"]["batch"] != stats["S3"]["batch"]:
        errors.append("batch mismatch")
    if errors:
        raise ValueError("FAIL | " + " | ".join(errors))


def reconcile(source, target, day, expected=145054):
    if source.dtypes != target.dtypes:
        raise ValueError("FAIL | column names, order or types differ")
    stats = {"SQL": profile(source, day), "S3": profile(target, day)}
    for label, s in stats.items():
        print(f"{label} | rows={s['rows']} | athletes={s['athlete_id']} | "
              f"batch={s['batch']} | null_rows={s['null_rows']} | wrong_date={s['wrong_date']}")
    check(stats, expected)
    # Equal counts plus multiset inclusion implies equality, regardless of row order.
    if source.exceptAll(target).limit(1).count():
        raise ValueError("FAIL | row contents differ")
    return stats


def download(client, bucket, day, path):
    if not inspect_day(client, bucket, day):
        raise FileNotFoundError(f"Missing partition for {day}")
    client.download_file(bucket, daily_key(day), str(path))


def main():
    import boto3
    from .config import load_config
    from .spark_session import create_spark_session
    from .transform import transform_data

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    day = parser.parse_args().day
    cfg = load_config("configs/dev.yaml")
    settings = load_config("configs/phase3.yaml")["watermark"]
    if not date.fromisoformat(settings["start_date"]) <= day <= date.fromisoformat(settings["end_date"]):
        parser.error("Date outside the configured snapshot range")
    if cfg["sqlserver"]["table"] != settings["source_table"]:
        parser.error("Source table mismatch")
    aws, sp = cfg["aws"], cfg["spark"]
    if not sp["master"].startswith("local["):
        parser.error("Local download requires local Spark")
    client = boto3.Session(profile_name=aws["profile"], region_name=aws["region"]).client("s3")
    with TemporaryDirectory(prefix="validate-athletes-") as tmp:
        path = Path(tmp).resolve() / "snapshot.parquet"
        download(client, aws["bucket_name"], day, path)
        spark = create_spark_session(
            app_name="ValidateDailyAthletes", master=sp["master"],
            jdbc_driver=sp["jdbc_driver"], hadoop_aws_package=sp["hadoop_aws_package"],
            aws_profile=aws["profile"], aws_region=aws["region"])
        try:
            target = spark.read.parquet(path.as_uri())
            source = transform_data(extract_day(spark, cfg, day)).persist()
            try:
                reconcile(source, target, day)
            finally:
                source.unpersist()
        finally:
            spark.stop()
    print(f"PASS | {day} | SQL and S3 match | watermark unchanged")


if __name__ == "__main__":
    main()
