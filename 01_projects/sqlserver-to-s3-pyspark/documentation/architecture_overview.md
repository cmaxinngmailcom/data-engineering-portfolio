# Phase 3 · Daily athlete snapshots

The [Python pipeline](../src/sqlserver_to_s3/incremental_pipeline.py) processes one calendar day per run. Each partition holds the full athlete snapshot for that day. An athlete can appear on multiple days, so uniqueness checks apply within each partition.

## Execution flow

```mermaid
flowchart TD
    W[Read the S3 watermark] --> D[Select next day and check optional expected date]
    D --> P[Inspect S3 file and Glue catalog]
    P -->|Preview| X[Report status and stop]
    P -->|Run| S[SQL Server · dbo.Athletes_Big]
    S -->|JDBC| T[Local PySpark · transform daily snapshot]
    T --> F[Amazon S3 · create or verify Snappy Parquet]
    F --> V[Read back Parquet and reconcile with source]
    V --> G{Glue partition registered?}
    G -->|No| C[Run crawler and verify partition]
    G -->|Yes| A[Amazon Athena · validate daily partition]
    C --> A
    A -->|Checks pass| M[Conditionally update S3 watermark]
    A -->|Mismatch| H[Stop without committing]
    classDef store fill:#e1f1ff,stroke:#246597,color:#123654
    classDef success fill:#dcfce7,stroke:#15803d,color:#14532d
    classDef stop fill:#fff1ed,stroke:#b73920,color:#802712
    class W,F store
    class M success
    class H stop
```

If the configured date range is complete, the pipeline exits before inspecting the daily file. An unexpected date stops the run before extraction. Preview reads metadata without starting Spark, running a crawler, submitting an Athena query or writing to S3.

## Storage and validation

| Resource | Purpose |
| --- | --- |
| `sqlserver-to-s3-pyspark/incremental/athletes/datekey=YYYYMMDD/athletes.snappy.parquet` | Daily S3 snapshot |
| `data_engineering_portfolio.athletes_incremental` | Glue table partitioned by string key `datekey` |
| `athena-query-results/sqlserver-to-s3-pyspark/incremental/` | Separate S3 prefix for Athena results |
| `sqlserver-to-s3-pyspark/control/watermarks/athletes_watermark.json` | Last successfully committed snapshot |

[PySpark validation](../src/sqlserver_to_s3/incremental_validate.py) compares transformed SQL Server data with the downloaded Parquet file. [Athena](../src/sqlserver_to_s3/incremental_athena.py) checks the partition against the source row count and batch ID, including key uniqueness, missing keys, batch consistency and load dates.

## Recovery

A file or catalog partition can exist before a day is committed. If a stage fails, preview again and confirm the pending date before retrying. The pipeline verifies existing data and skips the crawler when the correct partition is already registered. If another run updates the watermark, recheck the stored state before proceeding.

## Verified example

| Snapshot | Batch | Rows | S3 action |
| --- | ---: | ---: | --- |
| 2024-01-01 | 1 | 145,054 | Verified existing file |
| 2024-01-02 | 2 | 145,054 | Created and verified file |

Athena returned 290,108 snapshot rows across two partitions. The next preview selected January 3. These results cover two days of the [configured range](../configs/phase3.yaml).
