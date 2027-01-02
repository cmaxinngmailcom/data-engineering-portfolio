"""Preview or run the on-demand Glue crawler for the pending snapshot."""
import argparse
from datetime import date
import json
import subprocess
import sys
import time

from .incremental_load import ROOT, inspect_day

NAME = "athletes-incremental-crawler"
DB = "data_engineering_portfolio"
TABLE = "athletes_incremental"


def check(c):
    targets = c["Targets"]
    catalog = targets.get("CatalogTargets", [])
    if (len(catalog) != 1 or catalog[0]["DatabaseName"] != DB
            or catalog[0]["Tables"] != [TABLE]
            or any(v for k, v in targets.items() if k != "CatalogTargets")):
        raise ValueError("Unexpected crawler target")
    if c["State"] != "READY" or c.get("Schedule"):
        raise RuntimeError("Expected an idle, on-demand crawler")
    if (c["Role"].split("/")[-1] != "AWSGlueServiceRole-AthletesCrawler"
            or c["RecrawlPolicy"]["RecrawlBehavior"] != "CRAWL_EVERYTHING"
            or c["SchemaChangePolicy"] != dict(UpdateBehavior="LOG", DeleteBehavior="LOG")
            or json.loads(c["Configuration"])["CrawlerOutput"]["Partitions"]
            ["AddOrUpdateBehavior"] != "InheritFromTable"):
        raise ValueError("Unexpected crawler role or policy")


def registered(glue, root, key):
    try:
        p = glue.get_partition(DatabaseName=DB, TableName=TABLE,
                               PartitionValues=[key])["Partition"]
    except glue.exceptions.EntityNotFoundException:
        return False
    if (p["Values"] != [key] or
            p["StorageDescriptor"]["Location"].rstrip("/") != root + "datekey=" + key):
        raise ValueError("Unexpected partition value or S3 location")
    return True


def wait(glue, previous, timeout=900, interval=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        c = glue.get_crawler(Name=NAME)["Crawler"]
        last = c.get("LastCrawl") or {}
        start = last.get("StartTime")
        if c["State"] == "READY" and start and (previous is None or start > previous):
            if last.get("Status") != "SUCCEEDED":
                raise RuntimeError(f"Crawl {last.get('Status')} {last.get('ErrorMessage', '')}")
            return
        time.sleep(interval)
    raise TimeoutError("No fresh completed crawl. Check Glue before retrying.")


def execute(glue, s3, bucket, day, run=False, repeat=False):
    root = f"s3://{bucket}/{ROOT}"
    key = day.strftime("%Y%m%d")
    c = glue.get_crawler(Name=NAME)["Crawler"]
    check(c)
    table = glue.get_table(DatabaseName=DB, Name=TABLE)["Table"]
    keys = [(k["Name"], k["Type"]) for k in table["PartitionKeys"]]
    if (keys != [("datekey", "string")] or
            table["StorageDescriptor"]["Location"].rstrip("/") != root.rstrip("/")):
        raise ValueError("Unexpected table location or partition keys")
    if not inspect_day(s3, bucket, day):
        raise FileNotFoundError("Daily Parquet file missing")
    exists = registered(glue, root, key)
    print(f"{NAME} | READY | {DB}.{TABLE} | datekey={key} | S3 file present")
    print("Partition:", "REGISTERED" if exists else "MISSING")
    if not run:
        return "PREVIEW ONLY"
    if exists and not repeat:
        return "SKIPPED | partition already registered"
    subprocess.run([sys.executable, "-m", "sqlserver_to_s3.incremental_validate",
                    "--day", day.isoformat()], check=True)
    c = glue.get_crawler(Name=NAME)["Crawler"]
    check(c)
    previous = (c.get("LastCrawl") or {}).get("StartTime")
    glue.start_crawler(Name=NAME)
    print("Crawler started", flush=True)
    wait(glue, previous)
    if not registered(glue, root, key):
        raise RuntimeError("Crawl succeeded but partition missing")
    return f"SUCCEEDED | verified datekey={key}"


def main():
    import boto3
    from .config import load_config
    from .watermark import WatermarkStore

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", required=True, type=date.fromisoformat)
    parser.add_argument("--run", action="store_true", help="Start a billable crawl if needed")
    parser.add_argument("--repeat", action="store_true", help="Run even if registered")
    args = parser.parse_args()
    if args.repeat and not args.run:
        parser.error("--repeat requires --run")
    aws = load_config("configs/dev.yaml")["aws"]
    settings = load_config("configs/phase3.yaml")["watermark"]
    session = boto3.Session(profile_name=aws["profile"], region_name=aws["region"])
    s3 = session.client("s3")
    bucket = aws["bucket_name"]
    pending = WatermarkStore(s3, bucket, settings).next_day()
    if pending is None or pending.day != args.day:
        parser.error("Requested date is not the pending day")
    result = execute(session.client("glue"), s3, bucket, args.day, args.run, args.repeat)
    print(result + " | watermark unchanged")


if __name__ == "__main__":
    main()
