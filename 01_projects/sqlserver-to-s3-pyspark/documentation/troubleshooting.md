# Troubleshooting daily athlete snapshots

Record the intended day, last completed stage, exit code and Athena query ID if available. Capture `$LASTEXITCODE` immediately after the command under investigation. Another native command can replace it.

## Establish the current state

From the project root with the virtual environment active, use the [runbook](runbook.md) to confirm the configured AWS account and region. These PowerShell commands read AWS metadata without processing a day.

```powershell
$env:PYTHONPATH = "src"
python -m sqlserver_to_s3.incremental_pipeline
$LASTEXITCODE
```

A successful preview can return zero even when no load occurred. Check the pending date and the reported file and partition status.

## Diagnose by symptom

| Symptom | What to check | Next action |
| --- | --- | --- |
| Python cannot import sqlserver_to_s3 | Confirm the project root contains src and the virtual environment is active. | Set PYTHONPATH as above in the same session. |
| Expected date differs from pending date | Compare the requested day with the last committed day. | Stop if the day already committed. Investigate skipped dates before scheduling more work. |
| AWS access denied | Check the profile, region and bucket in configs/dev.yaml and the failing service operation. | Resolve access first. An access error cannot establish that the watermark is missing. |
| SQL Server read fails | Check the database connection, JDBC driver and source table. | Verify the source has the intended date and batch before retrying. |
| File and partition both missing | Check whether the day is new. | This is normal for an unprocessed day. Preview alone creates neither resource. |
| File exists but partition is missing | Check crawler state, target and latest crawl outcome. | Wait for an active crawl to finish. A retry verifies the existing file before requesting a crawl. |
| Partition exists but file is missing | Compare the Glue location with the expected datekey prefix. | Investigate the missing object before writing or changing catalog metadata. |
| Spark reports a mismatch | Compare schema, counts, required keys, batch, dates and row contents. | Preserve the Parquet file and investigate the mismatch using the [quality guide](data_quality.md). |
| Athena shows SUCCEEDED followed by FAIL | Compare expected and received metrics for the selected partition. | Resolve the discrepancy before retrying. Query execution success alone does not validate the data. |
| Timeout or conflict during commit | Read the watermark again and check for a concurrent run. | Follow the [recovery procedure](watermark_and_recovery.md). Never delete the watermark to force a replay. |

## Windows Spark cleanup errors

On both January runs, Spark reported a failure to delete a temporary copy of the SQL Server JDBC JAR. The logs also showed a successful commit, exit code 0 and the next pending date. A cleanup message alone is insufficient reason to repeat a load.

If the warning recurs, identify the exact temporary path from the log and check whether a process still holds the file. Avoid removing active Spark directories or the installed driver in the project jars folder. If the commit result is unclear, verify stored progress first.
