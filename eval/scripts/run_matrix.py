#!/usr/bin/env python3
"""Runs a plan one configuration at a time, each in a fresh JVM, with a timeout. A failed run is recorded and never retried.

Usage: run_matrix.py <plan.json> <results dir> [repeat numbers, e.g. 0 or 1,2]
A run that cannot start is skipped and recorded, so one failure cannot end the job.
Repeat 0 of every cell finishes before repeat 1 of any cell, so a time limit loses repeats and not whole cells.
All runs in one results directory must come from one commit, jar and plan, or the script refuses to start.
Method order is an independent seeded random permutation per repeat. Saved in schedule.jsonl with real sequence and time.
Plan keys: seed, repeats, methods, timeout_s, cells; optional master, driver_memory, spark_conf, jar, sync_to, max_file_opens.
max_file_opens caps the files all runs may ask Spark to read. A run that could pass the cap in its worst case is skipped and recorded.
Cell keys: name, layout, trace, answers; optional repeats, methods, extra, fraction_of, baseline_of.
A method named NAME@2 runs NAME as a second independent copy, which is the A/A control.
fraction_of with extra capacity-fraction sets the byte budget from that cell's unlimited PCC_INLINE cache.
baseline_of names the cell whose NO_CACHE runs a single-method cell is compared with.
"""
import fcntl
import hashlib
import json
import os
import pathlib
import random
import subprocess
import sys
import time


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


plan_path = sys.argv[1]
# BUCKET and AUTO let one saved plan name the bucket Terraform created
plan = json.loads(open(plan_path).read().replace("BUCKET", os.environ.get("BUCKET", "BUCKET")))
if plan.get("sync_to") == "AUTO":
    plan["sync_to"] = os.environ["OUT_URI"] + "/stage_bc"
results = pathlib.Path(sys.argv[2])
results.mkdir(parents=True, exist_ok=True)
lock = open("/tmp/pcc-matrix.lock", "w")
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)  # one benchmark configuration at a time

jar = plan.get("jar", "/work/eval/target/pcc-eval.jar")
if os.path.exists("GIT_SHA"):
    git_sha = open("GIT_SHA").read().strip()  # the bundle's commit, on a cluster
else:
    git_sha = subprocess.run(["git", "-c", "safe.directory=*", "-C", "/work", "rev-parse", "HEAD"],
                             stdout=subprocess.PIPE, universal_newlines=True, check=True).stdout.strip()
    dirty = subprocess.run(["git", "-c", "safe.directory=*", "-C", "/work", "status", "--porcelain", "--", "eval/src", "eval/scripts", "eval/pom.xml", "eval/docker", "src"],
                           stdout=subprocess.PIPE, universal_newlines=True, check=True).stdout.strip()
    if dirty:
        sys.exit("Refusing to run with uncommitted changes:\n" + dirty)
identity = dict(git_sha=git_sha, jar_sha256=sha256_file(jar), plan_sha256=sha256_file(plan_path))
identity_path = results / "identity.json"
if identity_path.exists():
    if json.load(open(identity_path)) != identity:
        sys.exit("Refusing to mix runs: this results directory holds another commit, jar or plan")
else:
    json.dump(identity, open(identity_path, "w"), indent=1)

spark_conf = plan.get("spark_conf", {"spark.ui.enabled": "false", "spark.sql.shuffle.partitions": "12"})
rng = random.Random(plan["seed"])
schedule = open(results / "schedule.jsonl", "a")
sequence = 0
only_reps = None if len(sys.argv) < 4 else {int(x) for x in sys.argv[3].split(",")}


def budget_from(cell, extra):
    extra = dict(extra)
    fraction = extra.pop("capacity-fraction", None)
    if fraction is not None:
        source = results / cell["fraction_of"] / "PCC_INLINE" / "rep0"
        if json.load(open(source / "run.json")).get("status") != "completed":
            raise ValueError(f"budget source {cell['fraction_of']} did not complete")
        rows = open(source / "queries.jsonl").read().strip().split("\n")
        extra["capacity-bytes"] = max(1, int(json.loads(rows[-1])["cache_bytes"] * fraction))
    return extra


def worst_opens(cell):
    # every query and the three warm-up scans reading every file of the layout
    return (sum(1 for x in open(cell["trace"]) if x.strip()) + 3) * int(cell["layout"].rsplit("_", 1)[1])


def spent_opens():
    total = 0
    for cell in plan["cells"]:
        for d in (results / cell["name"]).glob("*/rep*"):
            try:
                total += 3 * json.load(open(d / "run.json"))["data_files"] + sum(json.loads(x)["files_planned"] for x in open(d / "queries.jsonl") if x.strip())
            except (OSError, KeyError, ValueError):
                total += worst_opens(cell)  # a run that died without its numbers counts as its worst case
    return total


def sync():
    # results leave the cluster after every run, so a lost node loses at most the run in flight
    if plan.get("sync_to"):
        subprocess.run(["aws", "s3", "sync", "--only-show-errors", str(results), plan["sync_to"]], check=False)


for rep in range(max(cell.get("repeats", plan["repeats"]) for cell in plan["cells"])):
    for cell in plan["cells"]:
        if rep >= cell.get("repeats", plan["repeats"]):
            continue
        methods = cell.get("methods", plan["methods"])
        # always drawn, so a resumed or split run keeps the same orders
        order = rng.sample(methods, len(methods))
        if only_reps is not None and rep not in only_reps:
            continue
        for position, label in enumerate(order):
            sequence += 1
            out = results / cell["name"] / label / f"rep{rep}"
            if (out / "attempt.json").exists():
                continue  # already attempted: finished or failed, it stays as it is
            skipped = None
            if "max_file_opens" in plan and spent_opens() + worst_opens(cell) > plan["max_file_opens"]:
                skipped = "file-open cap reached"
            else:
                out.mkdir(parents=True, exist_ok=True)
                (out / "attempt.json").write_text(json.dumps(dict(sequence=sequence, started_epoch=round(time.time(), 1))))
                try:
                    extra = budget_from(cell, cell.get("extra", {}))
                except (OSError, ValueError, IndexError) as e:
                    skipped = str(e)
            if skipped:
                record = dict(cell=cell["name"], method=label, rep=rep, position=position, sequence=sequence, exit_code=-1, skipped=skipped)
                schedule.write(json.dumps(record) + "\n")
                schedule.flush()
                print(json.dumps(record), flush=True)
                continue
            args = ["--method", label.split("@")[0], "--data", cell["layout"], "--trace", "file://" + os.path.abspath(cell["trace"]),
                    "--out", "file://" + str(out.resolve()), "--git-sha", git_sha, "--jar-sha256", identity["jar_sha256"],
                    "--plan-sha256", identity["plan_sha256"], "--cell", cell["name"], "--rep", str(rep),
                    "--position", str(position), "--sequence", str(sequence), "--label", label]
            for k, v in sorted(extra.items()):
                args += [f"--{k}", str(v)]
            cmd = ["timeout", "--kill-after=30", str(plan.get("timeout_s", 900)), "spark-submit", "--master", plan.get("master", "local[6]"), "--deploy-mode", "client",
                   "--driver-memory", plan.get("driver_memory", "8g")]
            for k, v in sorted(spark_conf.items()):
                cmd += ["--conf", f"{k}={v}"]
            cmd += ["--class", "cloud.ControlledRunner", jar] + args
            started = time.time()
            with open(out / "spark.log", "w") as log:
                code = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT).returncode
            record = dict(cell=cell["name"], method=label, rep=rep, position=position, sequence=sequence, exit_code=code,
                          started_epoch=round(started, 1), wall_s=round(time.time() - started, 1), extra=extra)
            schedule.write(json.dumps(record) + "\n")
            schedule.flush()
            print(json.dumps(record), flush=True)
            sync()
