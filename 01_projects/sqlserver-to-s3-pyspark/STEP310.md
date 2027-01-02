# Athena reconciliation

Merge src and tests into the existing sqlserver-to-s3-pyspark project. Run from its root with the virtual environment active and Step 3.9 installed.

    $env:PYTHONPATH = "src"
    python -m pytest -q --noconftest tests/test_incremental_athena.py
    python -m sqlserver_to_s3.incremental_athena --day 2024-01-01 --batch 1

Preview reads the pending watermark, S3 listing and Glue partition. It prints SQL without submitting it. It cannot verify Athena output permissions.

## Live execution after preview

    python -m sqlserver_to_s3.incremental_athena --day 2024-01-01 --batch 1 --run
    $LASTEXITCODE

Supply the batch ID and expected row count from prior SQL validation. The default is 145054 rows, configurable with --rows. This checks aggregates against those expectations. It does not reread SQL Server or compare every field. It checks row count, three distinct key counts, duplicate IDs, missing keys, distinct batches, minimum and maximum batch, wrong or missing dates, wrong or missing date components and missing batches.

Each live invocation submits a fresh billable SELECT in primary, with results under athena-query-results/sqlserver-to-s3-pyspark/incremental/ in the configured bucket. The profile needs Athena start, status, results and stop permissions plus Glue read and appropriate S3 input and results access. Polling timeout defaults to 120 seconds. Use --timeout to adjust. If cancellation fails, inspect the printed query ID in Athena before retrying. A failed query, missing result or mismatch exits nonzero. No invocation advances the watermark.
