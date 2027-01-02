# SQL Server to Amazon S3 with PySpark

This project publishes daily athlete snapshots from SQL Server as Snappy Parquet files in Amazon S3. AWS Glue catalogs the partitions and Amazon Athena checks the data that downstream users can query. A Python orchestrator records progress only after the daily checks pass.

**Two validated days produced 290,108 snapshot rows across two partitions.** Each day contains a full snapshot, so the same athlete can appear on both dates. The pipeline processes one new calendar day per run.

[Architecture](documentation/architecture_overview.md) · [Visual walkthrough](documentation/TOI_SQLServer_to_S3_PySpark_Visual.pdf) · [Operator runbook](documentation/runbook.md)

## How the project evolved

| Phase | Implementation | What it demonstrates |
| --- | --- | --- |
| 1. Local ETL | [PySpark application](src/sqlserver_to_s3/main.py) | Read SQL Server through JDBC, trim text fields and write local Parquet for inspection. |
| 2. S3 publishing | [Output writer](src/sqlserver_to_s3/load.py) | Write partitioned Parquet directly to S3 using Hadoop S3A. |
| 3. Daily snapshots | [Incremental orchestrator](src/sqlserver_to_s3/incremental_pipeline.py) | Select the pending day, verify or create its file, register the partition, reconcile results and commit progress. |

## Daily workflow

```mermaid
flowchart TD
    W[Read S3 watermark] --> D[Select next calendar day]
    D --> S[Read SQL Server snapshot via JDBC]
    S --> P[Transform with local PySpark]
    P --> F[Create or verify daily Parquet file in S3]
    F --> V[Reconcile transformed source and downloaded file]
    V --> G[Verify Glue partition and crawl if missing]
    G --> A[Check partition in Athena]
    A -->|Checks pass| C[Conditionally update S3 watermark]
    A -->|Mismatch| H[Stop and preserve progress]
```

For January 2, the daily object key was

```text
sqlserver-to-s3-pyspark/incremental/athletes/datekey=20240102/athletes.snappy.parquet
```

- **File integrity.** Spark compares column names, order, types, counts and row contents. Equal counts plus an empty `exceptAll` difference verify that repeated rows occur the same number of times.
- **Query readiness.** The orchestrator checks the Glue location and string partition key. Athena returns the date key and 12 metrics covering volume, keys, batch consistency and calendar fields.
- **Recovery.** A failed run can leave a valid file or partition behind. A retry checks existing data. S3 conditional writes protect the watermark if a competing run changes it.

See the [technical workflow](documentation/data_workflow.md), [quality rules](documentation/data_quality.md) and [watermark recovery guide](documentation/watermark_and_recovery.md).

## Evidence from two runs

| Snapshot | Batch | SQL rows | Parquet rows | Athena rows | File action | Elapsed |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| 2024-01-01 | 1 | 145,054 | 145,054 | 145,054 | Verified existing | 34.4 s |
| 2024-01-02 | 2 | 145,054 | 145,054 | 145,054 | Created and verified | 70.9 s |

Both runs committed with exit code 0. The two files occupied 26.9 MiB. The next preview selected January 3. These observations cover two days of the configured January 1 through March 10, 2024 range.

**Failure test.** A standalone January 1 check deliberately expected 145,055 rows. Athena executed the query successfully, but the validator detected the one-row discrepancy in total rows and three distinct key counts. It returned exit code 1 and left the watermark unchanged.

## Try the project in Windows PowerShell

Run commands from `01_projects/sqlserver-to-s3-pyspark`. Use an isolated Python environment. The focused unit tests below use mocked services and skip the shared Spark fixtures.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-watermark.txt pytest
$env:PYTHONPATH = "src"
python -m pytest -q --noconftest tests/test_incremental_athena.py tests/test_incremental_pipeline.py
```

The recorded test sessions passed 19 Athena tests and 11 orchestration tests. These two suites cover result mismatches, timeouts, date guards, existing files, new loads and commit conflicts.

### Preview an existing AWS deployment

The live workflow also needs local PySpark, a compatible Java runtime, the SQL Server JDBC driver and SQL Server access to `dbo.Athletes_Big`. Review the [SQL scripts](sql/) before using them in a development database.

Verify the profile, region, bucket and Spark settings in `configs/dev.yaml` and the date range and watermark key in [phase3.yaml](configs/phase3.yaml). Keep credentials outside Git. The demonstrated deployment uses the Glue table `data_engineering_portfolio.athletes_incremental`, the on-demand crawler `athletes-incremental-crawler` and the Athena workgroup `primary`.

```powershell
python -m sqlserver_to_s3.incremental_pipeline
$LASTEXITCODE
```

Preview reads AWS metadata without starting Spark, writing objects, launching a crawl or submitting an Athena query. For a live run, follow the [runbook](documentation/runbook.md). The optional `--expect-day` guard checks the intended date. The `--run` flag enables processing and can incur AWS charges.

## Operating limits and handoff

Spark currently expects 145,054 rows per day. Review this assumption before using a dataset whose daily population changes. The conditional watermark update protects progress but does not roll back files or catalog entries after an interruption.

- [Lessons learned](documentation/lessons_learned.md) and [troubleshooting](documentation/troubleshooting.md)
- [Transfer of Information PDF](documentation/TOI_SQLServer_to_S3_PySpark.pdf) and [editable presentation](documentation/TOI_SQLServer_to_S3_PySpark.pptx)
