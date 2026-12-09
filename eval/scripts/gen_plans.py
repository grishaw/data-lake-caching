#!/usr/bin/env python3
"""Writes the run plans. A plan is a list of cells; a cell is one data layout, one query trace and the methods to run on it."""
import json
import os

# NO_CACHE@2 is a second no-cache run. Set against the first, it shows the noise of the cluster
ZIPF_METHODS = ["NO_CACHE", "NAIVE_CACHE", "EXACT_FILE", "PCC_INLINE", "NO_CACHE@2"]
# Eq. 5 weights of the paper: w1 for volume, w2 for coverage. Both 0 is LRU, the usual recency baseline
POLICIES = {"coverage": (0, 1), "volume": (1, 0), "lru": (0, 0)}
DATA = "s3://BUCKET/data"


def table3(files, **more):
    # one 100-query run per file count: its first 10 and 50 queries give the other two rows of the table
    return dict(name=f"table3_{files}", layout=f"{DATA}/random_{files}", trace="traces/paper_table3.jsonl", **more)


def zipf(files, methods=ZIPF_METHODS):
    return dict(name="zipf_contained_sorted", layout=f"{DATA}/sorted_{files}", trace="traces/smoke_zipf_contained.jsonl", methods=methods)


def limited(files, percent, policy):
    # PCC with the cache limited to a percent of the size it reaches without a limit, in the zipf cell of the same run
    w1, w2 = POLICIES[policy]
    return dict(name=f"budget{percent}_{policy}_sorted", layout=f"{DATA}/sorted_{files}", trace="traces/smoke_zipf_contained.jsonl", methods=["PCC_INLINE"],
                fraction_of="zipf_contained_sorted", baseline_of="zipf_contained_sorted", extra={"capacity-fraction": percent / 100, "w1": w1, "w2": w2})


def rest(sorted_files, random_files):
    # what the first two clusters did not run: the volume-optimized policy, with the two runs it is measured against, and the naive cache at the largest file count
    return [zipf(sorted_files, ["NO_CACHE", "PCC_INLINE"]), limited(sorted_files, 50, "volume"), limited(sorted_files, 25, "volume"),
            table3(random_files, methods=["NAIVE_CACHE"])]


def emr_conf(core_nodes):
    # fixed executors, so no method gains or loses workers between hits
    return {"spark.sql.shuffle.partitions": "64", "spark.dynamicAllocation.enabled": "false",
            "spark.executor.instances": str(core_nodes * 2), "spark.executor.cores": "4", "spark.executor.memory": "9g"}


base = dict(seed=20261030, repeats=1, methods=["NO_CACHE", "NAIVE_CACHE", "PCC_INLINE"])
emr = dict(master="yarn", driver_memory="8g", jar="pcc-eval.jar", sync_to="AUTO")
plans = {
    # every cloud number of the paper in one run. No cache at 50,000 files needs about 40 minutes, hence the timeout.
    # max_file_opens is the money guard: S3 bills per request, and 31 million opens at 4 requests each cost $50
    "full": dict(base, timeout_s=5400, spark_conf=emr_conf(9), max_file_opens=31_000_000, **emr,
                 cells=[table3(n) for n in (10000, 20000, 50000)] + [zipf(10000)]
                 + [limited(10000, percent, policy) for percent in (50, 25) for policy in POLICIES]),
    # 7.5 million opens at 4 requests each cost $12
    "rest": dict(base, timeout_s=5400, spark_conf=emr_conf(9), max_file_opens=7_500_000, **emr, cells=rest(10000, 50000)),
    # the same runs as "rest" on 3 nodes and a tenth of the data, to prove the path before the 10 nodes start
    "pilot": dict(base, timeout_s=1200, spark_conf=emr_conf(2), **emr, cells=rest(1000, 1000)),
    # the same again on one machine against a local S3 server, see sim_cloud.sh
    "sim": dict(base, timeout_s=900, master="local-cluster[3,2,2500]", driver_memory="3g", jar="pcc-eval.jar", sync_to="AUTO",
                spark_conf={"spark.ui.enabled": "false", "spark.sql.shuffle.partitions": "12"}, cells=rest(100, 100)),
}
os.makedirs("plans", exist_ok=True)
for name, plan in plans.items():
    with open(f"plans/{name}.json", "w") as f:
        json.dump(plan, f, indent=1)
print({k: sum(len(c.get("methods", v["methods"])) for c in v["cells"]) for k, v in plans.items()})
