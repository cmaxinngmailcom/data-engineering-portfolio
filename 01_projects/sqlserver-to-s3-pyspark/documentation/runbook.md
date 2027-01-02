# Phase 3 · Daily athlete snapshot runbook

Use this guide to inspect, process and verify one day from `dbo.Athletes_Big`. For a status check, stop after section 2. Only section 3 starts a load.

[Architecture](architecture_overview.md) · [Data workflow](data_workflow.md) · [Quality checks](data_quality.md) · [Recovery](watermark_and_recovery.md)

## 1. Prepare Windows PowerShell

Start in the `sqlserver-to-s3-pyspark` project root. Activate the existing virtual environment if needed. Run each command separately.

```powershell
.\.venv\Scripts\Activate.ps1
$env:PYTHONPATH = "src"
python -m sqlserver_to_s3.incremental_pipeline --help
```

Confirm the help output lists `--expect-day` and `--run`. Before continuing, check the following locally.

- The pipeline explicitly reads the AWS profile, region and bucket from `configs/dev.yaml`. Confirm the intended destination there. Shell variables alone do not override those settings.
- The SQL Server table must match the source in `configs/phase3.yaml`. Check the date range and watermark key. Keep credentials out of logs and screenshots.
- For execution, confirm SQL Server is reachable, the daily data is ready, local Spark can load the JDBC driver, and temporary disk space is available. Avoid overlapping runs.
- Confirm access to the data and watermark prefixes, Glue table and crawler, Athena workgroup and query results prefix. Preview does not test write permissions or JDBC connectivity.

## 2. Preview the next day

This reads AWS metadata and the watermark without writing data, launching the crawler or submitting an Athena query.

```powershell
python -m sqlserver_to_s3.incremental_pipeline
$LASTEXITCODE
```

| Output | Decision |
| --- | --- |
| `No pending snapshots` | Stop. The configured range is complete. |
| `Pending` and `PREVIEW ONLY` with exit code 0 | Compare the date with the intended snapshot. Review file and partition status below. |
| Unexpected date, access error or nonzero exit | Stop and investigate. Never change the intended date just to pass the guard. |

For a new day, both the S3 file and Glue partition may be missing. On a retry, the file may already exist. The pipeline checks it against the source and requests a crawl only if registration is missing. If Glue points to a missing file, investigate the discrepancy before execution.

## 3. Process one approved day

**Live operation.** This can create a Parquet object, start a Glue crawler, submit a billable Athena query, write query results and advance the S3 watermark. Skip this section during documentation review.

Enter the date from the work request. Preview it again with the date guard enabled.

```powershell
$day = Read-Host "Enter the intended snapshot date (YYYY-MM-DD)"
python -m sqlserver_to_s3.incremental_pipeline --expect-day "$day"
$LASTEXITCODE
```

Proceed only if the preview reports the intended pending day, `PREVIEW ONLY` and exit code 0. Keep the same PowerShell session and date. The guard checks the pending day again when execution starts.

```powershell
python -m sqlserver_to_s3.incremental_pipeline --expect-day "$day" --run
$runExit = $LASTEXITCODE
$runExit
```

## 4. Verify the outcome

1. Compare the SQL and S3 summaries. Both should show 145,054 rows and distinct athletes for the current dataset, the same batch, zero null rows and zero date errors.
2. Record the Athena query ID and look for `SUCCEEDED` followed by `PASS`. The validator reports `watermark unchanged` because the orchestrator commits afterward.
3. Confirm `COMMITTED` for the intended date, `watermark advanced` and exit code 0. A preview or completed range can also return 0, so the exit code alone cannot prove a commit.
4. Repeat the read-only preview in section 2. Expect the next calendar day, or completion after the final date. Stop before processing another day.

Keep a run record with the date, batch, SQL and S3 counts, Athena query ID, elapsed time, exit code, commit status and next preview result. Redact account details before sharing.

## 5. Handle an interruption

| Symptom | Operator action |
| --- | --- |
| Date guard rejects the request | Preview without a guard and compare the pending day with the work request. Check whether another run committed. |
| Spark cannot delete a temporary JDBC JAR on Windows | Check the commit line, exit code and next preview. Both January examples committed despite cleanup errors. Do not rerun solely to clear a warning. |
| Source, Parquet or Athena checks disagree | Preserve the file and query ID. Identify the failing check using the quality guide before retrying. |
| Crawler fails or times out | Check crawler status and partition location. Wait for an active crawl to finish before another attempt. |
| Commit conflict, lost connection or missing commit line | Treat progress as uncertain. Read the watermark and preview again before deciding whether to retry. |

Follow the [recovery procedure](watermark_and_recovery.md) if the outcome is unclear. Retry the original date only if it remains pending and the fault has been resolved. Never delete the watermark to force a replay.
