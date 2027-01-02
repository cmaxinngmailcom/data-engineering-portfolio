# One-day incremental pipeline

Merge src and tests into the project with Steps 3.5 through 3.10 installed. Use the project root and active virtual environment. Execute lines individually.

    $env:PYTHONPATH = "src"
    python -m pytest -q --noconftest tests/test_incremental_pipeline.py
    python -m sqlserver_to_s3.incremental_pipeline --expect-day 2024-01-01

Preview reads the watermark, daily object listing, crawler, Glue table and partition. It does not test SQL connectivity, data contents, Athena or write permissions.

## First live run after reviewing preview

    python -m sqlserver_to_s3.incremental_pipeline --expect-day 2024-01-01 --run
    $LASTEXITCODE
    python -m sqlserver_to_s3.incremental_pipeline

Live mode can publish a missing daily Parquet file, start a billable crawl for a missing partition, execute a billable Athena query and write the watermark. Use one operator at a time. Keep daily source snapshots stable and published files immutable. A full crawl can discover other folders. Existing partitions at the expected location satisfy the catalog check without another crawl. SQL and S3 validation still runs. Athena checks actual SQL batch and row counts against the catalog query. The inherited daily row requirement is 145054.

The Athena stage prints watermark unchanged before the pipeline commits. Look for COMMITTED, exit 0 and a subsequent preview showing January 2. An unguarded --run processes whichever day is pending, so retain the same date guard on retries.

## Recovery

Earlier failures stop before commit. Published files, Glue entries and Athena results may remain. Verify any timed-out AWS operation before retrying. On a commit conflict or uncertain network response, preview without a date guard to determine current state. Never manually advance the watermark to bypass a failed check. Correct any mismatch before retrying the same day. Each live retry may incur query costs.
