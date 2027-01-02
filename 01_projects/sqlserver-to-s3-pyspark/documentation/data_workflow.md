# Phase 3 · Daily athlete data workflow

The [pipeline](../src/sqlserver_to_s3/incremental_pipeline.py) processes one complete daily snapshot per invocation. The watermark determines which day comes next. The same athlete can appear on successive days, so count distinct athletes within each partition when validating a daily load.

See the [architecture diagram](architecture_overview.md) for the service boundaries.

## 1. Determine the pending day

The [watermark store](../src/sqlserver_to_s3/watermark.py) uses the date range in [phase3.yaml](../configs/phase3.yaml) and the last successful load date in S3. Processing starts on the configured start date and stops after the end date.

The optional `--expect-day` argument guards against processing an unintended day. It cannot override the watermark. For example, after January 2 was committed, specifying January 2 or January 4 returned exit code 1 because January 3 was pending.

From the project root, with the virtual environment active and the AWS profile configured, preview the next day in PowerShell.

```powershell
$env:PYTHONPATH = "src"
python -m sqlserver_to_s3.incremental_pipeline
```

Preview inspects S3 and Glue. It does not start Spark, write objects, launch a crawler or submit an Athena query. The remaining stages require `--run`.

## 2. Extract and transform

[Extraction](../src/sqlserver_to_s3/incremental_extract.py) reads the pending snapshot from SQL Server over JDBC. For January 2, the source predicate was equivalent to the following query.

```sql
SELECT *
FROM dbo.Athletes_Big
WHERE load_year = 2024
  AND load_month = 1
  AND load_day = 2
  AND load_date = CONVERT(date, '20240102', 112);
```

Local PySpark applies the [shared transformation](../src/sqlserver_to_s3/transform.py). The transformed data includes athlete identifiers, descriptive attributes, batch ID, source system, load timestamp and calendar fields. The source load date selects the snapshot even when the job runs on another date.

## 3. Publish and verify Parquet

The [loader](../src/sqlserver_to_s3/incremental_load.py) maps the date to a single object. The January 2 key was

```text
sqlserver-to-s3-pyspark/incremental/athletes/datekey=20240102/athletes.snappy.parquet
```

| Observed state | Action |
| --- | --- |
| Daily file absent | Stage one Snappy Parquet file locally and upload with `IfNoneMatch="*"` to prevent overwrites. |
| Daily file present | Verify its schema, count and contents against the transformed source. |
| Unexpected objects in the partition | Stop and inspect the prefix before retrying. |

[Reconciliation](../src/sqlserver_to_s3/incremental_validate.py) downloads the S3 object to temporary local storage. Spark compares column names, order, types, counts and row contents. The `exceptAll` comparison preserves duplicate occurrences, so matching row counts alone cannot conceal a substituted row.

## 4. Register and query the partition

The pipeline verifies that the Glue table points to the expected S3 root and uses a string partition key named `datekey`. If the partition is missing, it starts the [on-demand crawler](../src/sqlserver_to_s3/incremental_crawler.py), waits for completion and checks the partition location again. A valid existing registration skips the crawl.

[Athena reconciliation](../src/sqlserver_to_s3/incremental_athena.py) filters `data_engineering_portfolio.athletes_incremental` by the pending date key. The pipeline supplies the SQL source count and batch ID for that day.

| Check group | Required result |
| --- | --- |
| Volume and identity | Total rows and distinct counts for athlete ID, surrogate key and hash key each match the source count. |
| Key integrity | Zero duplicate athlete IDs and zero rows with missing keys. |
| Batch | One distinct batch, matching minimum and maximum IDs, and zero missing batch IDs. |
| Calendar | Load date and all three calendar components agree with the pending day. |

A successful query can still return incorrect data. The pipeline checks the returned values before committing.

## 5. Commit progress and recover safely

After validation, the pipeline passes the pending snapshot, batch ID and SQL, Parquet and Athena counts to `commit_success`. The conditional watermark update protects against stale progress writes. A file or Glue partition may remain after a failed run. Preview again before retrying and investigate any mismatch without deleting the partition or manually advancing the watermark.

## Observed runs

| Date | Batch | File action | Rows | Elapsed |
| --- | ---: | --- | ---: | ---: |
| 2024-01-01 | 1 | Verified existing | 145,054 | 34.4 s |
| 2024-01-02 | 2 | Created and verified | 145,054 | 70.9 s |

Both runs passed Athena validation and committed. A separate Athena query counted 290,108 snapshot rows across two partitions. The following preview selected January 3 and reported both the file and partition missing, consistent with a new day awaiting processing.
