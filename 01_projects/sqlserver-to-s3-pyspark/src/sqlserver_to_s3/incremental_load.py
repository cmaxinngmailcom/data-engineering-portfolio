"""Step 3.7. One local Spark driver, one daily file, no checkpoint changes."""
import argparse
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from .incremental_extract import extract_day, validate_snapshot

ROOT = "sqlserver-to-s3-pyspark/incremental/athletes/"


def daily_key(day):
    if type(day) is not date:
        raise ValueError("Expected a calendar date")
    return f"{ROOT}datekey={day:%Y%m%d}/athletes.snappy.parquet"


def inspect_day(client, bucket, day):
    key = daily_key(day)
    prefix = key.rsplit("/", 1)[0] + "/"
    response = client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=2)
    keys = [item["Key"] for item in response.get("Contents", [])]
    if response.get("IsTruncated") or keys not in ([], [key]):
        raise RuntimeError(f"Unexpected objects under {prefix}. Inspect before continuing.")
    return bool(keys)


def publish(client, bucket, day, file):
    # A concurrent create returns an error. Never fall back to an unconditional PUT.
    with file.open("rb") as body:
        client.put_object(Bucket=bucket, Key=daily_key(day), Body=body, IfNoneMatch="*")


def verify(df, other, expected):
    if df.dtypes != other.dtypes or other.count() != expected:
        raise ValueError("Parquet schema or count differs from source")
    # With equal counts, a one-way multiset difference detects any changed rows.
    if df.exceptAll(other).take(1):
        raise ValueError("Parquet content differs from transformed source")


def load_day(spark, client, bucket, day, df, expected=145054):
    from pyspark.sql import functions as F
    from .transform import transform_data

    exists = inspect_day(client, bucket, day)
    data = transform_data(df).persist()
    try:
        stats = data.agg(
            F.count("*").alias("rows"), F.countDistinct("athlete_id").alias("athletes"),
            F.min("load_date").alias("first_day"), F.max("load_date").alias("last_day"),
            F.min("batch_id").alias("batch"), F.max("batch_id").alias("last_batch"),
            F.count("load_date").alias("dates"), F.count("batch_id").alias("batches")
        ).first().asDict()
        validate_snapshot(day, stats, expected)
        if stats["dates"] != expected or stats["batches"] != expected:
            raise ValueError("Null date or batch")
        with TemporaryDirectory(prefix="athletes-") as tmp:
            folder = Path(tmp).resolve()
            if not exists:
                stage = folder / "stage"
                data.coalesce(1).write.option("compression", "snappy").parquet(stage.as_uri())
                files = list(stage.glob("part-*.parquet"))
                if len(files) != 1:
                    raise RuntimeError("Expected one staged file")
                verify(data, spark.read.parquet(files[0].as_uri()), expected)
                publish(client, bucket, day, files[0])
            local = folder / "readback.parquet"
            client.download_file(bucket, daily_key(day), str(local))
            verify(data, spark.read.parquet(local.as_uri()), expected)
            if not inspect_day(client, bucket, day):
                raise RuntimeError("Partition disappeared")
        return "VERIFIED EXISTING" if exists else "CREATED AND VERIFIED"
    finally:
        data.unpersist()


def main():
    import boto3
    from .config import load_config
    from .watermark import WatermarkStore

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-day", type=date.fromisoformat, metavar="YYYY-MM-DD")
    args = parser.parse_args()
    cfg = load_config("configs/dev.yaml")
    settings = load_config("configs/phase3.yaml")["watermark"]
    aws, sp = cfg["aws"], cfg["spark"]
    if cfg["sqlserver"]["table"] != settings["source_table"]:
        raise ValueError("Source table mismatch")
    bucket = aws["bucket_name"]
    client = boto3.Session(profile_name=aws["profile"], region_name=aws["region"]).client("s3")
    pending = WatermarkStore(client, bucket, settings).next_day()
    if pending is None:
        print("No pending days")
        return
    day = pending.day
    print(f"Pending day: {day} | s3://{bucket}/{daily_key(day)}")
    if args.write_day is None:
        exists = inspect_day(client, bucket, day)
        print("PREVIEW ONLY | " + ("existing file to verify" if exists else "empty partition"))
        return
    if day != args.write_day:
        parser.error("Requested date differs from pending date. No write.")
    if not sp["master"].startswith("local["):
        raise ValueError("Local staging requires Spark local mode")
    from .spark_session import create_spark_session
    spark = create_spark_session(
        app_name="AthletesDailyLoad", master=sp["master"], jdbc_driver=sp["jdbc_driver"],
        hadoop_aws_package=sp["hadoop_aws_package"], aws_profile=aws["profile"],
        aws_region=aws["region"])
    try:
        result = load_day(spark, client, bucket, day, extract_day(spark, cfg, day))
        print(f"{result} | {day} | rows=145054 | watermark unchanged")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
