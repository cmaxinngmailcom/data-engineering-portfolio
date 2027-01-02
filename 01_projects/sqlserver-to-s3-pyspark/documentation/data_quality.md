# Phase 3 · Data quality and reconciliation

Each daily snapshot should contain one row per athlete. The pipeline validates the transformed SQL Server extract against the S3 Parquet file, then checks what Athena can read through the Glue catalog. Only the [pipeline](../src/sqlserver_to_s3/incremental_pipeline.py) advances the watermark after both stages pass.

## What Spark verifies

The [Spark validator](../src/sqlserver_to_s3/incremental_validate.py) downloads the daily file and applies the same checks to both datasets.

| Rule | Acceptance criteria |
| --- | --- |
| Schema | Column names, order and Spark data types match. |
| Volume | Each dataset has 145,054 rows, the current default used by the pipeline. |
| Identity | Distinct counts for athlete_id, athlete_sk and athlete_hash_key each equal the row count. |
| Completeness | No row has a null in any required field listed below. |
| Calendar | The load date and its year, month and day components match the pending date. |
| Batch | Each dataset contains one distinct batch ID and both IDs match. |
| Row contents | After equal counts are established, `source.exceptAll(target)` returns no rows. |

Required fields are `athlete_id`, `athlete_sk`, `athlete_hash_key`, `batch_id`, `source_system`, `load_timestamp`, `load_date`, `load_year`, `load_month` and `load_day`.

The row comparison preserves duplicate occurrences and ignores row order. For example, changing one athlete's name in Parquet could leave every key count unchanged. Spark would still detect the changed row.

**Scope.** The comparison starts from the transformed extract. It cannot detect a transformation error shared by both datasets. A legitimate change in daily population also requires review because Spark currently expects a fixed count.

## What Athena verifies

The [Athena validator](../src/sqlserver_to_s3/incremental_athena.py) queries one string partition in `data_engineering_portfolio.athletes_incremental`. It expects the exact column headers and one result row with no continuation token. A missing partition that returns no data row fails validation.

The log reports **12 checks**. The validator compares the partition key separately as part of the same result, giving 13 returned fields. The orchestrator supplies the validated SQL row count and batch ID.

| Result field | Expected value |
| --- | --- |
| `datekey` | Pending day formatted as YYYYMMDD |
| `total_records` | SQL row count |
| `unique_athlete_ids` | SQL row count |
| `unique_surrogate_keys` | SQL row count |
| `unique_hash_keys` | SQL row count |
| `duplicate_athlete_ids` | 0 repeated non-null ID occurrences |
| `missing_keys` | 0 rows missing any of the three keys |
| `distinct_batches` | 1 |
| `min_batch_id` | SQL batch ID |
| `max_batch_id` | SQL batch ID |
| `wrong_load_dates` | 0 |
| `wrong_date_components` | 0 |
| `missing_batch_ids` | 0 |

Athena uses `IS DISTINCT FROM` for the calendar checks, so a null date or date component counts as a mismatch.

## Observed results

| Load date | Batch | Rows | Distinct athlete IDs | Distinct surrogate keys | Distinct hash keys |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2024-01-01 | 1 | 145,054 | 145,054 | 145,054 | 145,054 |
| 2024-01-02 | 2 | 145,054 | 145,054 | 145,054 | 145,054 |

The two partitions held **290,108 snapshot rows**. An athlete can appear on both days. The combined row count therefore cannot establish the number of distinct people.

### Controlled failure on January 1

A standalone Athena check passed twice with 145,054 expected rows. Raising the expectation to 145,055 left the stored data untouched. Athena reported `SUCCEEDED` because the query executed, but the validator returned exit code 1 because total rows and all three distinct counts were 145,054. The standalone check left the watermark unchanged.

## Investigating a failure

1. Record the day, batch, expected and actual values, and Athena query ID if available.
2. If Spark fails, inspect the source date predicate, required fields, schema and daily file. For equal counts with different contents, compare the affected rows.
3. If Spark passes and Athena fails, verify the Glue partition location, query filter and returned metrics before considering a reload.
4. Follow the [recovery guide](watermark_and_recovery.md) to confirm the pending day. A standalone Athena pass does not commit a snapshot.

For implementation details, see the [data workflow](data_workflow.md), [Athena tests](../tests/test_incremental_athena.py) and [pipeline tests](../tests/test_incremental_pipeline.py).
