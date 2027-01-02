# Step 3.7 – One daily snapshot
Use the project root, active .venv and PowerShell. Keep the ZIP outside the repo.
Run each line separately.

~~~powershell
$env:PYTHONPATH = "src"
$env:PYSPARK_PYTHON = "$env:VIRTUAL_ENV\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "$env:VIRTUAL_ENV\Scripts\python.exe"
python -m pytest -q --noconftest tests/test_watermark.py tests/test_incremental_extract.py tests/test_incremental_load.py
python -m sqlserver_to_s3.incremental_load
~~~

The preview reads the checkpoint and lists the pending date prefix. Check for 31 passing tests, the intended bucket, 2024-01-01 and an empty partition before the first upload. Stop on errors or unexpected files. The write requires SQLSERVER_PASSWORD, local Spark with the existing JDBC setup, local temporary storage and S3 list, read and put permissions.

Run the following line once to publish and again to verify the retry. Check $LASTEXITCODE immediately after each run. Expect zero and CREATED AND VERIFIED followed by VERIFIED EXISTING.

~~~powershell
python -m sqlserver_to_s3.incremental_load --write-day 2024-01-01
~~~

The local driver stages one file for this small 145,054-row daily dataset. Spark compares schema, counts and all transformed rows including duplicates. Boto3 uploads conditionally to a fixed key and downloads the object for verification. Use one writer. Keep temporary storage private. If validation fails after upload, the object remains. Investigate before continuing. No automatic overwrites or deletion. No Glue, Athena or watermark update in this step. The same date stays pending.
