"""Preview or process one pending athletes snapshot."""
import argparse
from datetime import date
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time

from . import incremental_athena as athena, incremental_crawler as crawler
from . import incremental_load as loader, incremental_validate as validation
from .watermark import WatermarkStore


def load_and_check(cfg, s3, bucket, day):
    from .spark_session import create_spark_session
    from .transform import transform_data
    from .incremental_extract import extract_day

    sp, aws = cfg["spark"], cfg["aws"]
    if not sp["master"].startswith("local["):
        raise ValueError("Local staging requires local Spark")
    spark = create_spark_session(
        app_name="DailyAthletes", master=sp["master"], jdbc_driver=sp["jdbc_driver"],
        hadoop_aws_package=sp["hadoop_aws_package"], aws_profile=aws["profile"],
        aws_region=aws["region"])
    try:
        df = extract_day(spark, cfg, day)
        print(loader.load_day(spark, s3, bucket, day, df))
        with TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / "snapshot.parquet"
            validation.download(s3, bucket, day, path)
            source = transform_data(df).persist()
            try:
                return validation.reconcile(source, spark.read.parquet(path.as_uri()), day)
            finally:
                source.unpersist()
    finally:
        spark.stop()


def catalog(glue, bucket, day, apply=False):
    root = f"s3://{bucket}/{loader.ROOT}"
    key = f"{day:%Y%m%d}"
    c = glue.get_crawler(Name=crawler.NAME)["Crawler"]
    crawler.check(c)
    t = glue.get_table(DatabaseName=crawler.DB, Name=crawler.TABLE)["Table"]
    if (t["StorageDescriptor"]["Location"].rstrip("/") != root.rstrip("/")
            or [(k["Name"], k["Type"]) for k in t["PartitionKeys"]] != [("datekey", "string")]):
        raise ValueError("Unexpected Glue table location or partition keys")
    if crawler.registered(glue, root, key):
        print("Glue partition REGISTERED")
        return
    if not apply:
        print("Glue partition MISSING")
        return
    previous = (c.get("LastCrawl") or {}).get("StartTime")
    glue.start_crawler(Name=crawler.NAME)
    crawler.wait(glue, previous)
    if not crawler.registered(glue, root, key):
        raise RuntimeError("Partition missing after crawl")


def execute(store, cfg, s3, glue, client, run=False, guard=None):
    pending = store.next_day()
    if pending is None:
        print("No pending snapshots")
        return
    day = pending.day
    if guard is not None and guard != day:
        raise ValueError(f"Expected {guard}, pending {day}")
    bucket = cfg["aws"]["bucket_name"]
    exists = loader.inspect_day(s3, bucket, day)
    print(f"Pending {day} | S3 file {'present' if exists else 'missing'}")
    catalog(glue, bucket, day)
    if not run:
        print("PREVIEW ONLY | no writes, crawl or Athena query | watermark unchanged")
        return
    stats = load_and_check(cfg, s3, bucket, day)
    sql = stats["SQL"]
    if not loader.inspect_day(s3, bucket, day):
        raise RuntimeError("Daily file missing after validation")
    catalog(glue, bucket, day, apply=True)
    result = athena.reconcile(client, bucket, day, sql["batch"], rows=sql["rows"], run=True)
    print(f"Committing {day}", flush=True)
    store.commit_success(pending, snapshot_date=day, batch_id=sql["batch"],
                         source_count=sql["rows"], parquet_count=stats["S3"]["rows"],
                         athena_count=int(result["total_records"]), crawler_succeeded=True)
    print(f"COMMITTED | {day} | watermark advanced")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true", help="Process and commit one day")
    parser.add_argument("--expect-day", type=date.fromisoformat, help="Require this pending day")
    args = parser.parse_args()
    import boto3
    from .config import load_config
    cfg = load_config("configs/dev.yaml")
    settings = load_config("configs/phase3.yaml")["watermark"]
    if cfg["sqlserver"]["table"] != settings["source_table"]:
        parser.error("Source table mismatch")
    aws = cfg["aws"]
    session = boto3.Session(profile_name=aws["profile"], region_name=aws["region"])
    s3 = session.client("s3")
    store = WatermarkStore(s3, aws["bucket_name"], settings)
    execute(store, cfg, s3, session.client("glue"), session.client("athena"),
            args.run, args.expect_day)


if __name__ == "__main__":
    start = time.monotonic()
    try:
        main()
    except Exception as exc:
        sys.exit(f"FAIL | {exc} | preview before retrying")
    finally:
        print(f"Elapsed {time.monotonic() - start:.1f}s")
