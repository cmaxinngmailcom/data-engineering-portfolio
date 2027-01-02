# Lessons from the first two daily snapshots

The [incremental workflow](data_workflow.md) processes a full snapshot for each calendar day. The first two runs exercised different starting conditions.

| Day | Starting state | Outcome | Elapsed |
| --- | --- | --- | ---: |
| January 1, 2024 | Parquet file present and Glue partition registered | Verified existing file and committed batch 1 | 34.4 s |
| January 2, 2024 | File and partition absent | Created and verified file and committed batch 2 | 70.9 s |

Both runs passed the Athena checks. The elapsed times cover the whole pipeline. Two runs cannot establish a typical runtime or isolate the cost of crawling.

## Define uniqueness within each snapshot

Each partition held 145,054 rows and 145,054 distinct athlete IDs. The same athlete can appear on successive days. Report the combined 290,108 as snapshot rows. To count people across days, calculate distinct IDs over the entire interval.

## Test the failure path

A controlled January 1 check raised the expected count by one to 145,055. Athena executed successfully, but the validator reported four mismatches in total rows and the three distinct key counts. It exited with code 1 and left the watermark unchanged. Monitoring should capture the validator outcome as well as the Athena query status.

The [quality checks](data_quality.md) also compare complete rows in Spark. A changed name could pass every key count yet fail that comparison. A defect in the shared transformation could still affect both sides, so test transformation rules independently.

## Distinguish stored data from committed progress

January 1 already had a queryable file before the pipeline committed the day. The watermark determines what remains pending. After the second commit, the preview selected January 3. Date guards for January 2 and January 4 both failed, protecting against accidental replay and skipped days.

## Improvements to evaluate

- Review the fixed 145,054-row expectation before onboarding snapshots with a changing population. Preserve an independent completeness check.
- Capture separate extraction, upload, crawl and query timings before optimizing runtime.
- Track temporary JDBC files left by Spark on Windows. Both observed runs committed despite cleanup errors. Follow the [troubleshooting guide](troubleshooting.md) before considering a retry.
