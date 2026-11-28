# Reproducing the local checks

Everything runs in one container with fixed limits (6 CPU, 12 GB). One benchmark configuration runs at a time.
The local runs check the method. Their numbers say nothing about cloud performance.

## Setup

From the repo root:

```bash
git worktree add ../pcc-eval-original 581036c
colima start pcc --cpu 8 --memory 16 --disk 80 --runtime docker
export DOCKER_HOST=unix://$HOME/.colima/pcc/docker.sock
cd eval
scripts/fetch_spark.sh
docker compose --profile lab build
docker compose --profile lab up -d
docker compose exec -T lab bash scripts/build.sh
```

## Data

SF1, then SF10 for the unchanged original, which cannot finish at SF1:

```bash
docker compose exec -T lab bash -c 'spark-submit --master "local[6]" --driver-memory 8g --files /opt/tpch-dbgen/dbgen,/opt/tpch-dbgen/dists.dss --class cloud.PrepareData target/pcc-eval.jar 1 1 /work/eval/data/sf1/stage file:///work/eval/data/sf1 random:100,sorted:100,skewqty:100'
docker compose exec -T lab bash -c 'spark-submit --master "local[6]" --driver-memory 8g --files /opt/tpch-dbgen/dbgen,/opt/tpch-dbgen/dists.dss --class cloud.PrepareData target/pcc-eval.jar 10 6 /work/eval/data/sf10/stage file:///work/eval/data/sf10 random:1000,random:10000,sorted:1000,sorted:10000'
```

## Stage A: unchanged original

```bash
docker compose exec -T lab bash scripts/run_original.sh data/sf1/random_100 results/stage_a_original/sf1_q10 10 50 1 50 1
docker compose exec -T lab bash scripts/run_original.sh data/sf1/random_100 results/stage_a_original/sf1_q50 50 50 1 50 1
docker compose exec -T lab bash scripts/run_original.sh data/sf10/random_1000 results/stage_a_original/sf10_q10 10 500 1 50 1
```

The two SF1 runs are expected to fail with a null error on an empty sum. The SF10 run may too, because the query generator is unseeded.

## Everything else, in one clean batch

Run from a clean commit. This generates the workloads and plans, then runs the matrix and the answer checks:

```bash
docker compose exec -T lab bash scripts/local_all.sh
```

`run_matrix.py` refuses a results directory from another commit, jar or plan. Move the old directory aside to rerun.

The held-out mix. It was not used while the runner was developed, and it ran once at the end:

```bash
docker compose exec -T lab python3 scripts/run_matrix.py plans/local_heldout.json results/local_heldout
docker compose exec -T lab python3 scripts/analyze.py results/local_heldout plans/local_heldout.json
```

## Grisha's simulator: Table 4 and Figs. 8 to 14

The unchanged `local.Benchmark` from the original jar, one command per result. Each takes 1 to 9 hours:

```bash
docker compose exec -T lab java -cp "/work-original-build/caching-1.0-SNAPSHOT.jar:/root/.m2/repository/org/tinspin/tinspin-indexes/2.1.3/tinspin-indexes-2.1.3.jar:/root/.m2/repository/ch/ethz/globis/phtree/phtree/2.8.2/phtree-2.8.2.jar:/opt/spark/jars/commons-lang3-3.12.0.jar" local.Benchmark <arguments>
```

| Result | Arguments |
|---|---|
| Fig. 8, 50,000 files | `10 1000000 50000 10000 2000 -1 1 0 LINKED_LIST SIMPLE` |
| Fig. 9, 100,000 files | `10 1000000 100000 10000 2000 -1 1 0 LINKED_LIST SIMPLE` |
| Fig. 10, 200,000 files | `10 1000000 200000 10000 2000 -1 1 0 LINKED_LIST SIMPLE` |
| Fig. 11, 5 columns | `5 1000000 100000 10000 2000 -1 1 0 LINKED_LIST SIMPLE` |
| Fig. 12, 20 columns | `20 1000000 100000 10000 2000 -1 1 0 LINKED_LIST SIMPLE` |
| Fig. 13, 50 columns | `50 1000000 100000 10000 2000 -1 1 0 LINKED_LIST SIMPLE` |
| Fig. 14, policies | `10 1000000 100000 10000 2000 100 0 0 LINKED_LIST CACHE_POLICY` |
| Table 4, indexes | `10 100000 10000 80000 10000 -1 0 0 LINKED_LIST SPATIAL_INDEXES` |

Table 4 is not a full reproduction. The unchanged code printed the 10,000 and 20,000 query rows, then ran out of Java heap.
The complete Table 4 run used a copy of `local/Benchmark.java` with the Quad-tree cache removed, so it has no Quad-tree column.

## Stop

```bash
docker compose --profile lab down
colima stop pcc
```
