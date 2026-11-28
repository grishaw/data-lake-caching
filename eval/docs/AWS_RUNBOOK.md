# Cloud run

How the cloud runs were done, and how to repeat them. The results are in `SUMMARY.md`.

## What the runs cost

Prices in eu-north-1, the only region this account allows: m6g.2xlarge with EMR $0.405 per node hour, S3 GET and HEAD $0.40 per million requests, PUT and LIST $5.00 per million.
The costs below are computed from the cluster hours and the bucket's request counts, not read from the bill.

| Run | Nodes | Hours | S3 requests | Cost |
|---|---|---|---|---|
| Pilot | 3 | 0.9 | 2.4 million | about $2 |
| Full run, first cluster (stopped after 7 of 24 runs) | 10 | 2.2 | 45.7 million | about $28 |
| Full run, second cluster (the other 14 runs) | 10 | 2.1 | 45.4 million | about $27 |

S3 requests cost about twice as much as compute. Spark makes about 4 requests for each file it opens, and without a cache every query opens every file.
So the cost of a plan depends on its queries and file counts more than on the clock, and `max_hours` alone does not cap it.
Each cloud plan therefore has `max_file_opens`, and `cloud.sh` also stops the cluster when the bucket's request count passes `MAX_S3_REQUESTS`.

Order inside the job: data, the plan's first repeat of every cell, the unchanged original code, then the other repeats.

## Before the first run

The account allows one region, eu-north-1, and its on-demand limit starts low. The pilot needs 24 vCPUs and the full run 80, so the limit must be raised first. `preflight.sh` stops the run until it is.
If the account has a spend limit, raise it above the cost of the run first. When the limit is reached AWS stops the machines in the middle of the job.

## Steps

Sign in:

```bash
export PROFILE=<your AWS profile> EXPECTED_ACCOUNT=<its account ID>
```

```bash
aws login --profile "$PROFILE"
```

Start the local container and build the bundle at the current commit:

```bash
cd eval && export DOCKER_HOST=unix://$HOME/.colima/pcc/docker.sock
```

```bash
colima start pcc && docker compose --profile lab up -d
```

```bash
docker compose exec -T lab bash scripts/build.sh
```

```bash
docker compose exec -T lab bash scripts/bundle.sh
```

Run the pilot. Terraform shows its plan and asks for `yes`:

```bash
caffeinate -i ./scripts/cloud.sh pilot
```

Compute stops by itself. The script downloads results to `results/cloud_pilot`, removes everything, and checks for leftovers. Sign-in lasts at most 12 hours. If it stops, sign in again and run:

```bash
caffeinate -i ./scripts/cloud.sh finish pilot
```

If a job fails or hits its limit, compute has stopped and the bucket is kept. Read `results/cloud_pilot/progress.log`, then remove everything:

```bash
./scripts/cloud.sh destroy pilot
```

If a run was stopped from outside, for example by the account's spend limit, the bucket still holds the data. A second cluster can run what is missing on it:

```bash
MAX_S3_REQUESTS=58000000 caffeinate -i ./scripts/cloud.sh resume resume
```

`plans/resume.json` lists the missing runs and `infra/profiles/resume.tfvars` sets the cluster. Results go to `results/cloud_resume`. The first run's results move to `results_first_run` in the bucket.

Check the pilot against the independent oracle, on the local SF10 copy of the same data. Build the layouts first if `data/sf10` lacks them:

```bash
docker compose exec -T lab bash -c 'spark-submit --master "local[6]" --driver-memory 8g --files /opt/tpch-dbgen/dbgen,/opt/tpch-dbgen/dists.dss --class cloud.PrepareData target/pcc-eval.jar 10 6 /work/eval/data/sf10/stage file:///work/eval/data/sf10 random:1000,sorted:1000,skewqty:1000'
```

```bash
docker compose exec -T lab python3 scripts/analyze.py results/cloud_pilot/stage_bc plans/pilot.json --data-root data/sf10
```

## Pilot pass criteria

All must hold before the full run:

1. Every planned run has `status: completed`, and the two `analyze.py` checks report no problems.
2. `progress.log` reaches `done`.
3. `scan_bytes_read` is above zero on EMRFS and plausible against Parquet file sizes.
4. `spark_default_parallelism` in `run.json` is close to 16 on the pilot and 72 on the full run, and the recorded plans show `PushedFilters`.
5. The noise check (no cache against itself, the `NO_CACHE@2` runs) is not separated. If it is, raise `MIN_EFFECT` in `analyze.py` and record why.
6. Requests per file are known from the S3 metrics, joined to `schedule.jsonl` by time, and checked against the bill. The full estimate is then redone.
7. `check_leftovers.sh` reports no leftovers.
8. At least one unchanged-original case prints a `Bottom line`. A null error at `Benchmark.java:122` from an empty result is expected sometimes at this scale.

## Rehearsal, no AWS

```bash
(cd infra && terraform test)
```

```bash
docker compose exec -T lab bash scripts/sim_cloud.sh
```

```bash
python3 -m venv /tmp/moto && /tmp/moto/bin/pip install "moto[all,server]==5.1.4" "setuptools<80"
```

```bash
scripts/rehearse_terraform.sh /tmp/moto/bin/moto_server pilot
```

## Leftovers

`terraform destroy` removes the bucket, network, roles and instance profile. Two things stay and cost nothing: the terminated cluster's record in the EMR console for about two months,
and the service-linked role `AWSServiceRoleForEMRCleanup` if EMR creates it. Terraform state stays on your Mac, so there is no state bucket. Your `~/.aws/config` is not changed.
