# Cloud run

Nothing here has run on AWS. Every step was rehearsed locally except the real EMR cluster, EMRFS and YARN. Those are what the pilot is for.

## Prices

From AWS's price list for eu-north-1, the only region this account allows, fetched 31 Oct 2026: EC2 m6g.2xlarge $0.328 per hour, EMR $0.077 per node hour, gp3 $0.0836 per GB-month,
S3 storage $0.023 per GB-month, GET and HEAD $0.40 per million, PUT and LIST $5.00 per million. Public IPv4 addresses are about $0.005 per hour each, from memory.

## Pilot: about $4.25 to $7.80

| Item | Basis | Cost |
|---|---|---|
| Compute | 3 nodes x $0.405 x at most 3 h | at most $3.65 |
| Disk and addresses | 384 GB, 3 addresses, 3 h | $0.18 |
| S3 storage | A few GB for a day | $0.01 |
| S3 requests | Up to 1.1 million file opens x 3 requests | $1.32 |
| Total | | about $4.25 at the expected 2.3 hours, about $7.80 at the 3-hour limit and the local 9 requests per file |

It proves the path on real EMR, sets the noise floor with a two-repeat A/A cell, and measures S3 requests per file.

## Full: about $55 to $120 with the pilot

The grid agreed with Grisha, at 100 queries. Its first 10 and 50 queries give the other rows. No cache, naive and one-scan PCC run at all three file counts: three times at 10,000 files, once at 20,000 and 50,000. Other cells stay local.

| Item | Basis | Cost |
|---|---|---|
| Compute | 10 nodes x $0.405 x about 5.2 h, limit 8 h | about $21, at most $32 |
| Disk and addresses | 1,280 GB, 10 addresses, 5.2 h | about $1 |
| S3 requests | About 25 million file opens x 3 requests | about $30 |
| Total | | about $52, or $56 with the pilot |

These are estimates. Query time is about 3.3 hours from the paper's Table 3, and data generation is a guess of about 1.5 hours. The local S3 client made about 9 requests per file, which would put S3 near $90 and the total near $120.

So read the pilot's requests per file first. Above about 5, run 50,000 files at 50 queries, which gives up that one 100-query cell. S3 requests depend on the plan, not the clock, so `max_hours` alone does not cap them.

Order inside the job: data, 10,000 files, 20,000, 50,000, then the unchanged original at 10,000 files and 10 queries.

## Before the first run

The account allows one region, eu-north-1, and its on-demand limit starts low. The pilot needs 24 vCPUs and the full run 80, so the limit must be raised first. `preflight.sh` stops the run until it is.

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
5. The A/A cell is not separated. If it is, raise `MIN_EFFECT` in `analyze.py` and record why.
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
