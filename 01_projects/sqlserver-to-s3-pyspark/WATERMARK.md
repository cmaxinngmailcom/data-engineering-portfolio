# Phase 3 daily watermark

Extract into the sqlserver-to-s3-pyspark project root. The four dependencies are listed separately for reference. Keep the existing requirements.txt and dev.yaml. No installation is needed if the packages are already installed.

Run from PowerShell in the activated virtual environment.

~~~powershell
$env:PYTHONPATH = "src"
python -m pytest -q --noconftest tests/test_watermark.py
~~~

The tests mock S3. The date range in configs/phase3.yaml is the fixed simulation range and the tests assume it is unchanged. Use a separate key per environment. For eventual integration use load_config("configs/phase3.yaml")["watermark"] and pass this mapping, the existing bucket name and a boto3 S3 client to WatermarkStore(client, bucket, settings).

Use one writer. Call next_day() before extraction. None means the configured range is complete. Only NoSuchKey initializes the range. S3 may return AccessDenied for missing objects without appropriate list permission. Investigate permissions instead of treating that error as first use. Investigate unexpected checkpoint deletion before restarting.

Process only pending.day. Stop on a missing or incomplete snapshot. Confirm one batch, unique athlete IDs, matching dates, correct partition location and data quality before calling commit_success. Pass the source date, batch, independently measured counts and actual crawler outcome as in tests/test_watermark.py. The module trusts these inputs. It does not run the pipeline. Conditional writes guard the checkpoint only. They cannot protect concurrent writes to the Parquet partition. After an ambiguous write failure reread the checkpoint before retrying. Historical corrections require separate backfill handling.
