# Step 3.8 – Independent daily validation

Extract into the project root alongside STEP37.md. Use the active project virtual environment and the same PowerShell session as Step 3.7.

~~~powershell
$env:PYTHONPATH = "src"
python -m pytest -q --noconftest tests/test_watermark.py tests/test_incremental_extract.py tests/test_incremental_load.py tests/test_incremental_validate.py
python -m sqlserver_to_s3.incremental_validate --day 2024-01-01
$LASTEXITCODE
~~~

Run each command separately. Stop on test failures. The live command downloads the single expected S3 object into a private temporary directory and queries the specified date in SQL Server using the existing JDBC reader. It applies the existing trim rules and compares column names, types, order and every row, including duplicate frequencies. A matching result cannot independently verify the business logic of the shared transformations.

The demo expects 145,054 rows, unique athlete IDs, surrogate keys and hash keys, non-null mandatory fields, matching date components and one matching batch. Optional fields may be null. The date is explicit so previously loaded dates can be audited without moving the watermark. Run with a stable source and no concurrent writes to the partition.

Look for PASS and exit code 0. On failure, inspect the SQL and S3 metrics or exception before taking action. No upload, deletion of S3 data, checkpoint update, Glue run or Athena query is performed.
