# Phase 3 · Watermark management and failure recovery

The S3 watermark records the last daily athlete snapshot that passed validation and was committed. A Parquet file, a Glue partition or a successful Athena query alone cannot establish that a day is complete.

See the [architecture](architecture_overview.md) and [data workflow](data_workflow.md) for the stages preceding the commit.

## How the pipeline selects a day

[Phase 3 configuration](../configs/phase3.yaml) defines an inclusive range from 2024-01-01 through 2024-03-10. The [watermark store](../src/sqlserver_to_s3/watermark.py) reads this key in the configured bucket.

```text
sqlserver-to-s3-pyspark/control/watermarks/athletes_watermark.json
```

| Read result | Pipeline behavior |
| --- | --- |
| S3 returns `NoSuchKey` | Select the configured start date. If prior commits are known, investigate the missing object before running. |
| Valid record before the end date | Select the following calendar day and retain the S3 ETag for the commit. |
| Valid record at the end date | Report `No pending snapshots` and stop. |
| Access denied, malformed JSON, invalid record or missing ETag | Stop. Resolve the error before attempting a load. |

The optional `--expect-day` guard rejects a date that differs from the pending day. It cannot force a replay or skip a day.

## Example from the first successful load

```json
{
  "pipeline_name": "sqlserver_to_s3_athletes",
  "source_table": "dbo.Athletes_Big",
  "status": "SUCCESS",
  "last_successful_load_date": "2024-01-01",
  "last_successful_datekey": "20240101",
  "last_successful_batch_id": 1,
  "records_processed": 145054
}
```

This record makes January 2 the next pending day. The row count belongs to one snapshot. After January 2 committed, Athena counted 290,108 rows across both days and the pipeline preview selected January 3.

## What protects a commit

1. The [orchestrator](../src/sqlserver_to_s3/incremental_pipeline.py) reconciles SQL Server and Parquet, verifies the Glue partition and checks Athena results. An existing valid partition satisfies the catalog requirement without another crawl.
2. The store checks the pending date, configured range, integer batch ID, successful catalog check and matching positive integer counts from SQL Server, Parquet and Athena.
3. The store reads the pending day again. A changed date or ETag invalidates the original plan.
4. S3 accepts the first write only if the key is absent (`IfNoneMatch="*"`). Later writes require the original ETag (`IfMatch`). These conditions protect the watermark if a competing write occurs after the second read.

The conditional write protects progress. It does not lock the entire pipeline or roll back files and partitions created earlier.

## Recovery procedure

Record the intended date, last completed stage, exit code and Athena query ID if available. From the project root, activate the project environment and use the configured AWS profile. These PowerShell commands preview the current state without advancing it.

```powershell
$env:PYTHONPATH = "src"
python -m sqlserver_to_s3.incremental_pipeline
$LASTEXITCODE
```

| Symptom | Next action |
| --- | --- |
| Expected and pending dates differ | Confirm the intended day. If the pipeline has advanced, verify the earlier commit before scheduling any more work. |
| Source extraction failed | Check SQL Server connectivity and the intended daily source rows. Retry only after the cause is resolved. |
| File exists but Glue partition is missing | Check crawler status and permissions. A retry verifies the existing file before starting a required crawl. |
| Unexpected S3 objects, schema differences or row mismatches | Preserve the objects. Compare the source snapshot, file contents and partition path before deciding how to repair the data. |
| Athena query failed or returned unexpected values | Inspect the query ID, execution status, counts, keys, batch and dates. Correct the cause before retrying. |
| Write conflict, timeout or interrupted commit | Read the watermark again. If the intended date is already committed, stop. If the outcome remains uncertain, investigate before retrying. |
| Previously valid watermark is missing or invalid | Verify the account, bucket, key and configuration. Review prior versions if available and reconcile the last confirmed snapshot before restoring state. |

For an intentional retry, first preview with `--expect-day YYYY-MM-DD`, substituting the original date. Append `--run` only after confirming that the same day remains pending and the fault has been resolved. An unguarded run could process the following day.

## Confirm recovery

Look for `COMMITTED` with the intended date, check exit code 0 and preview again. Expect the next calendar day or completion at the configured end date. If the log ends after Athena reports `PASS`, verify the stored watermark before assuming the commit succeeded.

The [watermark tests](../tests/test_watermark.py) cover initialization, invalid records, read failures, date progression and write conflicts. The [pipeline tests](../tests/test_incremental_pipeline.py) cover preview, date guards, existing and new snapshots, stage failures and commit conflicts.
