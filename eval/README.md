# Cloud evaluation

The cloud experiments of the paper: PCC against no cache, a naive cache and an exact-file cache, on AWS EMR with the data in S3.
The paper's code in `src/` is not changed. The runner here calls its cache classes directly.

## Setup

| | |
|---|---|
| Cluster | AWS EMR 6.10.1, 10 nodes of m6g.2xlarge (8 vCPU and 32 GB each), region eu-north-1 |
| Spark | 3.3.1 on YARN, 18 executors with 4 cores and 9 GB each |
| Data | TPC-H `lineitem`, SF100: about 600 million rows, 25 GB of Parquet in S3 |
| Files | 10,000, 20,000 and 50,000 with rows in random order, and 10,000 sorted by ship date |

## Methods

| Name in the code | What it does |
|---|---|
| `NO_CACHE` | Plain Spark |
| `NAIVE_CACHE` | Keeps the result of a query, and uses it again only for exactly the same predicate |
| `EXACT_FILE` | Keeps the list of files that have matching rows, and uses it again only for exactly the same predicate |
| `PCC_INLINE` | The cache of the paper, with the same containment rule and the same threshold (half of the files) |

## How a run is measured

- Every method answers the same saved queries. Each method runs in a new JVM, and the order of the methods is random.
- The time of a method is the sum over its queries. It is also given as a percent of the no-cache time on the same queries.
- PCC collects the coverage set in the same scan that answers the query, so this cost is inside its time.
  `cloud.Benchmark` collects it with a second scan, after its timer stops.
- A limited cache has a limit in bytes. The limit is a share of the size the cache reaches without a limit on the same queries.
  The cache evicts by Eq. 5 of the paper: `w1 = 1` is volume-optimized, `w2 = 1` is coverage-optimized, and both 0 is LRU.
- S3 requests are counted by the bucket (CloudWatch request metrics).
- Every answer is compared with the no-cache answer to the same query.

## Results

The 100 queries of Tables 1 and 2 come from the query generator of the paper. No query repeats exactly, so the naive cache never hits.
The rows for 10 and 50 queries are the first 10 and 50 queries of the 100-query run.

**Table 1.** Time in seconds: PCC / no cache / naive cache.

| Queries | 10,000 files | 20,000 files | 50,000 files |
|---|---|---|---|
| 10 | 56.5 / 62.0 / 63.0 | 76.5 / 96.9 / 98.8 | 140 / 206 / 208 |
| 50 | 174 / 294 / 294 | 207 / 483 / 482 | 313 / 1037 / 1044 |
| 100 | 327 / 580 / 582 | 392 / 963 / 957 | 573 / 2080 / 2105 |

**Table 2.** More details for the 100 queries. "Best possible" is the number of files that really have matching rows, so no file-level cache can read fewer.

| Files | PCC time, % of no cache | Files read per query, PCC | Best possible | S3 requests, no cache (millions) | S3 requests, PCC (millions) | Cache size (MB) |
|---|---|---|---|---|---|---|
| 10,000 | 56% | 2,570 | 892 | 4.1 | 1.6 | 8.4 |
| 20,000 | 41% | 4,299 | 920 | 7.5 | 2.6 | 8.6 |
| 50,000 | 28% | 9,418 | 938 | 16.8 | 5.1 | 8.8 |

**Table 3.** Zipf workload, 50 queries on the 10,000 sorted files. Some predicates are much more popular than others, and many queries are narrower versions of a popular one.
"Limited to 50%" means that the cache may use half of the size it reaches without a limit.

| Method | Hit ratio | Files read per query | Time, % of no cache |
|---|---|---|---|
| Naive cache | 22% | 7,800 | 78% |
| Exact-file cache | 22% | 7,802 | 81% |
| PCC | 36% | 6,407 | 70% |
| PCC, cache limited to 50%, coverage-optimized | 34% | 6,606 | 72% |
| PCC, cache limited to 50%, volume-optimized | 24% | 7,606 | 79% |
| PCC, cache limited to 50%, LRU | 34% | 6,606 | 71% |
| PCC, cache limited to 25%, coverage-optimized | 28% | 7,204 | 76% |
| PCC, cache limited to 25%, volume-optimized | 8% | 9,201 | 93% |
| PCC, cache limited to 25%, LRU | 26% | 7,403 | 79% |
| No cache, second run (noise check) | 0% | 10,000 | 100% |

## Where the numbers come from

The numbers come from three clusters of the same type. Every number in the tables is from one run.

1. 10,000 and 20,000 files, then PCC at 50,000 files. A spend limit on the AWS account stopped this cluster.
2. 50,000 files (PCC and no cache) and Table 3, except the two volume-optimized rows. It also repeated 10,000 files, and PCC took 60% of the no-cache time there instead of 56%.
3. The naive cache at 50,000 files and the two volume-optimized rows, with a no-cache run of the Zipf workload to compare them with (plan `rest`).

All the runs, with the repeats, are in [results/summary.md](results/summary.md).
The plan `full` runs everything on one cluster.

## How to run

You need Docker, Terraform, the AWS CLI and an AWS account that allows 80 on-demand vCPUs in eu-north-1.

```bash
cd eval
scripts/fetch_spark.sh
docker compose --profile lab build
docker compose --profile lab up -d
docker compose exec -T lab bash scripts/build.sh     # builds the jar
docker compose exec -T lab bash scripts/bundle.sh    # collects what the cluster needs, at the current commit
export PROFILE=<your AWS profile> EXPECTED_ACCOUNT=<its account ID>
./scripts/cloud.sh pilot                             # 3 nodes and a tenth of the data, to prove the path
./scripts/cloud.sh full
```

`cloud.sh` creates a bucket and a cluster with Terraform and asks for `yes` first. The cluster generates the data, runs the plan and stops by itself.
The script then downloads the results to `results/cloud_<profile>`, removes everything it created, and checks that nothing is left.

To test without AWS:

```bash
(cd infra && terraform test)
docker compose exec -T lab bash scripts/sim_cloud.sh   # the whole job on this machine, against a local S3 server
```

## Cost

S3 requests cost more than the machines: Spark makes about 4 requests for each file it opens, and without a cache every query opens every file.
The pilot costs about $1 and the plan `full` about $50. Three guards bound the cost:

- `max_file_opens` in the plan: a run that could pass this number of file opens is skipped.
- `MAX_S3_REQUESTS` in `cloud.sh`: above this request count the script stops the cluster.
- `max_hours` in the profile: the job is cut after this time.

## Files

| Path | What it is |
|---|---|
| `src/main/java/cloud/ControlledRunner.java` | Runs one method on one list of queries and writes one JSON row per query |
| `src/main/java/cloud/CacheStore.java` | The caches and the eviction |
| `src/main/java/cloud/PrepareData.java` | Generates `lineitem` with dbgen and writes the Parquet files |
| `scripts/gen_traces.py`, `scripts/gen_plans.py` | Write the queries and the run plans |
| `scripts/run_matrix.py` | Runs a plan, one method at a time |
| `scripts/analyze.py` | Checks every answer and writes the summary |
| `results/summary.md` | Every run, with its time, hits, files read, S3 requests and cache size |
| `scripts/cloud.sh`, `scripts/cloud_run.sh` | Start a run from your machine; the job on the cluster |
| `infra/` | Terraform for the bucket, the network and the cluster |
