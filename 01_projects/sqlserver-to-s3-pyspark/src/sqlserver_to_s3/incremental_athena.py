"""Check one pending athletes snapshot against its expected Athena aggregates."""
import argparse
from datetime import date
import sys
import time

DB = "data_engineering_portfolio"
TABLE = "athletes_incremental"


def query(day):
    if type(day) is not date:
        raise TypeError("Expected calendar date")
    return f"""SELECT datekey,
 COUNT(*) AS total_records,
 COUNT(DISTINCT athlete_id) AS unique_athlete_ids,
 COUNT(DISTINCT athlete_sk) AS unique_surrogate_keys,
 COUNT(DISTINCT athlete_hash_key) AS unique_hash_keys,
 COUNT(athlete_id) - COUNT(DISTINCT athlete_id) AS duplicate_athlete_ids,
 COUNT_IF(athlete_id IS NULL OR athlete_sk IS NULL OR athlete_hash_key IS NULL) AS missing_keys,
 COUNT(DISTINCT batch_id) AS distinct_batches,
 MIN(batch_id) AS min_batch_id,
 MAX(batch_id) AS max_batch_id,
 COUNT_IF(load_date IS DISTINCT FROM DATE '{day.isoformat()}') AS wrong_load_dates,
 COUNT_IF(load_year IS DISTINCT FROM {day.year} OR load_month IS DISTINCT FROM {day.month}
          OR load_day IS DISTINCT FROM {day.day}) AS wrong_date_components,
 COUNT_IF(batch_id IS NULL) AS missing_batch_ids
FROM {DB}.{TABLE}
WHERE datekey = '{day:%Y%m%d}'
GROUP BY datekey"""


def expected(day, rows, batch):
    return dict(datekey=f"{day:%Y%m%d}", total_records=rows, unique_athlete_ids=rows,
                unique_surrogate_keys=rows, unique_hash_keys=rows, duplicate_athlete_ids=0,
                missing_keys=0, distinct_batches=1, min_batch_id=batch, max_batch_id=batch,
                wrong_load_dates=0, wrong_date_components=0, missing_batch_ids=0)


def verify(response, target):
    rows = response["ResultSet"]["Rows"]
    if len(rows) != 2 or response.get("NextToken"):
        raise ValueError("Expected a header and exactly one partition result")
    header, values = [[v.get("VarCharValue") for v in r["Data"]] for r in rows]
    if header != list(target) or len(values) != len(header):
        raise ValueError("Unexpected Athena result columns")
    actual = dict(zip(header, values))
    errors = [f"{k} expected {v}, received {actual[k]}" for k, v in target.items()
              if actual[k] != str(v)]
    if errors:
        raise ValueError(", ".join(errors))
    return actual


def wait(client, qid, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        execution = client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        status = execution["Status"]
        state = status["State"]
        if state == "SUCCEEDED":
            stats = execution.get("Statistics", {})
            print(f"SUCCEEDED | bytes={stats.get('DataScannedInBytes')} | "
                  f"engine_ms={stats.get('EngineExecutionTimeInMillis')}")
            return
        if state not in ("QUEUED", "RUNNING"):
            raise RuntimeError(f"{qid} {state} {status.get('StateChangeReason', '')}")
        time.sleep(max(0, min(2, deadline - time.monotonic())))
    client.stop_query_execution(QueryExecutionId=qid)
    raise TimeoutError(f"{qid} timed out, cancellation requested")


def reconcile(client, bucket, day, batch, rows=145054, timeout=120, run=False):
    sql = query(day)
    if rows <= 0 or timeout <= 0:
        raise ValueError("Rows and timeout must be positive")
    output = f"s3://{bucket}/athena-query-results/sqlserver-to-s3-pyspark/incremental/"
    print(f"primary | {day} | expected rows={rows} batch={batch} | {output}")
    if not run:
        print(sql)
        print("PREVIEW ONLY | no query submitted | watermark unchanged")
        return
    qid = client.start_query_execution(
        QueryString=sql, WorkGroup="primary",
        QueryExecutionContext=dict(Database=DB, Catalog="AwsDataCatalog"),
        ResultConfiguration=dict(OutputLocation=output),
        ResultReuseConfiguration=dict(ResultReuseByAgeConfiguration=dict(Enabled=False))
    )["QueryExecutionId"]
    print(f"QueryExecutionId={qid}", flush=True)
    wait(client, qid, timeout)
    actual = verify(client.get_query_results(QueryExecutionId=qid), expected(day, rows, batch))
    print(f"PASS | {day} | 12 checks | watermark unchanged")
    return actual


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--batch", type=int, required=True, help="Batch verified in SQL Server")
    parser.add_argument("--rows", type=int, default=145054)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--run", action="store_true", help="Submit a billable SELECT")
    args = parser.parse_args()
    import boto3
    from .config import load_config
    from .watermark import WatermarkStore
    from .incremental_crawler import registered
    from .incremental_load import ROOT, inspect_day

    aws = load_config("configs/dev.yaml")["aws"]
    bucket = aws["bucket_name"]
    session = boto3.Session(profile_name=aws["profile"], region_name=aws["region"])
    s3 = session.client("s3")
    settings = load_config("configs/phase3.yaml")["watermark"]
    pending = WatermarkStore(s3, bucket, settings).next_day()
    if pending is None or pending.day != args.day:
        parser.error("Expected the pending day")
    if not inspect_day(s3, bucket, args.day):
        parser.error("Missing daily S3 file")
    if not registered(session.client("glue"), f"s3://{bucket}/{ROOT}", f"{args.day:%Y%m%d}"):
        parser.error("Missing Glue partition")
    reconcile(session.client("athena"), bucket, args.day, args.batch,
              args.rows, args.timeout, args.run)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        sys.exit(f"FAIL | {exc} | watermark unchanged")
