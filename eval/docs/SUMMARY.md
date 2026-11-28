# Summary

Evaluation of "Predicate Containment Caching in Cloud Data Lakes": local runs on a laptop, and cloud runs on AWS EMR with the data in S3.

`src/`, `pom.xml` and `README.md` are the same as commit `581036c`. Everything new is under `eval/`.
`CHANGES.md` lists each difference from the original benchmark. `REPRODUCE.md` has the local commands and `AWS_RUNBOOK.md` the cloud ones.

## What ran

| Runs | Setup | Count | Answers | Summary |
|---|---|---|---|---|
| Local workloads | Laptop, SF1, 100 files | 205 | All match the oracle, a separate implementation of the queries (`scripts/oracle.py`) | `results/final_20261126/local/summary.md` |
| Local, skewed mixes and 10% budget | Laptop, SF1, 100 files | 46 | All match | `results/final_20261126/local_extra/summary.md` |
| Local Table 3 | Laptop, SF1, 100 files | 9 | All match | `results/final_20261126/local_table3/summary.md` |
| Local Table 3, more files | Laptop, SF10, 1,000 and 10,000 files | 18 | All match | `results/final_20261126/local_sf10/summary.md` |
| Local noise check on skewed data | Laptop, SF1, 100 files | 6 | All match | `results/final_20261126/local_aa_skew/summary.md` |
| Local held-out mix, run once | Laptop, SF1, 100 files | 12 | All match | `results/final_20261126/local_heldout/summary.md` |
| Local Zipf, more files | Laptop, SF10, 1,000 and 10,000 files | 24 | All match | `results/zipf_20261126/local_sf10_zipf/summary.md` |
| Cloud pilot | EMR, 3 nodes, SF10, 1,000 files in S3 | 18 | All methods agree with no cache, and all match the oracle on a local copy of the data | `results/cloud_pilot/stage_bc/summary.md` |
| Cloud full run, first cluster | EMR, 10 nodes, SF100 in S3 | 7 | All methods agree with no cache | `results/cloud_full/stage_bc/summary.md` |
| Cloud full run, second cluster | Same, same data | 14 | All methods agree with no cache | `results/cloud_resume/stage_bc/summary.md` |
| Unchanged original code | Laptop and both cloud setups | | Finishes at SF10 and SF100. Stops with a null error at SF1 when a query returns no rows | `results/stage_a_original/` |

The first cloud cluster was stopped by a spend limit on the AWS account after 7 of its 24 runs, so its summary lists the other runs as missing.
`plans/resume.json` ran them on a second cluster of the same type, on the same data.
Because of this, 10,000 files ran once on each cluster and not three times, and the naive cache did not run at 50,000 files.

## Main result

Table 3 of the paper, 100 queries, time in seconds. PCC is the method `PCC_INLINE` in the code: the coverage set is collected in the same scan that answers the query.
In the original code the coverage set is collected by a second scan after the query, and the query timer stops before that scan (`cloud/Benchmark.java`).
With the second scan kept and its time counted (the method `PCC` in the runner), PCC takes 123%, 98% and 38% of the no-cache time at 100, 1,000 and 10,000 files on the laptop. That version did not run in the cloud.

| Files | Where | No cache | PCC | PCC time as a percent of no cache |
|---|---|---|---|---|
| 100 | Laptop, SF1 | 10.7 | 8.9 | 83% |
| 1,000 | Laptop, SF10 | 48.6 | 32.1 | 66% |
| 10,000 | Laptop, SF10 | 376.8 | 87.5 | 23% |
| 10,000 | S3, SF100, first cluster | 580 | 327 | 56% |
| 10,000 | S3, SF100, second cluster | 588 | 354 | 60% |
| 20,000 | S3, SF100 | 963 | 392 | 41% |
| 50,000 | S3, SF100 | 2,080 | 573 | 28% |

The paper's Table 3 has 341 / 607, 391 / 910 and 681 / 2056 seconds for PCC / no cache at the three cloud sizes. Its PCC times do not include the coverage scan.

## Other findings

1. With the official Q6 and Q1 parameters most files hold matching rows, so there is nothing to skip, and PCC costs 109% to 120% of no cache.
2. On sorted files Spark already skips most of the data with Parquet min/max statistics, so a file-level cache has less to save.
3. The naive cache is the cheapest method when queries repeat exactly, and gives nothing when they do not.
4. The repo's test-default ranges return no rows on every query at SF1, so their numbers say little about speed.
   With skewed data 15 of the 50 Zipf queries return no rows; on the other 35 PCC takes 109% of no cache.
5. S3 requests cost more than compute in the cloud runs: 3.3 to 4.0 requests per file opened. PCC at 50,000 files made 30% of the requests of no cache.

## Not covered

Joins, string predicates, a real query log, and a comparison with the row-range cache of Schmidt et al., whose code is not public.
