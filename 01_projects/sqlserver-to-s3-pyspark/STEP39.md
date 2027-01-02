# Step 3.9.5 — On-demand Glue crawler

Merge src and tests into the existing project root. Use its active virtual environment, Boto3, dev.yaml and phase3.yaml. Confirm the dev profile is data-engineering and the region is us-east-1. Run each PowerShell line separately.

    $env:PYTHONPATH = "src"
    python -m pytest -q --noconftest tests/test_incremental_crawler.py
    python -m sqlserver_to_s3.incremental_crawler --day 2024-01-01

Preview checks the pending day, Glue settings, table location, partition key, S3 object listing and partition metadata. MISSING is normal before discovery. REGISTERED means the expected partition location already exists. Neither result proves row counts.

## Later, after preview

    python -m sqlserver_to_s3.incremental_crawler --day 2024-01-01 --run

This skips a registered partition. Otherwise it reruns SQL/S3 validation, starts a billable crawl and checks the partition after a fresh successful completion. Add --repeat only for an intentional billable rerun. Run one operator at a time. StartCrawler returns no run ID, so the module compares LastCrawl.StartTime with the prior value. If polling times out after about 15 minutes, check Glue history before retrying. The crawler may still be running. Recrawl all scans the whole table prefix and can register other days too. Only the requested day is validated.

Check in Athena after discovery.

    SELECT count(*) AS total_records
    FROM data_engineering_portfolio.athletes_incremental
    WHERE datekey = '20240101';

Expected 145054. The module never advances the watermark or runs Athena. Keep January 2 pending until reconciliation and orchestration are in place.
