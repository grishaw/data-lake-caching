#!/usr/bin/env python3
"""Writes every run plan. Each cell says what it checks.

Same cells and same traces locally and in the cloud, listed by priority: repeat 0 of every cell runs first.
"""
import json
import os

# the original two-scan PCC stays in the runner for reproduction, and no plan runs it
METHODS = ["NO_CACHE", "NAIVE_CACHE", "EXACT_FILE", "PCC_INLINE"]
# both weights 0 is LRU, the usual recency baseline
POLICIES = [("volume", 1, 0), ("coverage", 0, 1), ("lru", 0, 0)]
AA = METHODS + ["NO_CACHE@2"]


def cells(data, files, traces, heldout):
    layout = lambda kind: f"{data}/{kind}_{files}"
    trace = lambda name: f"{traces}/{name}.jsonl"
    out = [
        # the paper's own query generator; seeds are the replication here, because one seed can be a lucky outlier
        dict(name="paper_generator_seed1", layout=layout("random"), trace=trace("smoke_paper_dec1998"), methods=AA, answers="ranges, hit ratios"),
        dict(name="official_q6_sorted", layout=layout("sorted"), trace=trace("smoke_official_q6"), answers="realistic parameters, Spark pruning on"),
        dict(name="zipf_contained_sorted", layout=layout("sorted"), trace=trace("smoke_zipf_contained"), methods=AA, answers="Zipfian popularity, narrowed variants of popular predicates"),
        dict(name="share_repeat0_sorted", layout=layout("sorted"), trace=trace("smoke_share_repeat0"), answers="gain beyond repeats: no exact repeats"),
        dict(name="share_repeat30_sorted", layout=layout("sorted"), trace=trace("smoke_share_repeat30"), repeats=1, answers="gain beyond repeats: half and half"),
        dict(name="share_repeat60_sorted", layout=layout("sorted"), trace=trace("smoke_share_repeat60"), repeats=1, answers="gain beyond repeats: repeats only"),
        dict(name="paper_generator_seed2", layout=layout("random"), trace=trace("smoke_paper_dec1998_s2"), repeats=1, answers="several seeds"),
        dict(name="paper_generator_seed3", layout=layout("random"), trace=trace("smoke_paper_dec1998_s3"), repeats=1, answers="several seeds"),
        dict(name="paper_rounded_random", layout=layout("random"), trace=trace("smoke_paper_rounded"), repeats=1, answers="fair exact matching: bounds clipped to the data"),
        dict(name="paper_test_ranges_random", layout=layout("random"), trace=trace("smoke_paper_test_ranges"), repeats=1, answers="the ranges in the test defaults"),
        dict(name="zipf_sorted", layout=layout("sorted"), trace=trace("smoke_zipf"), repeats=1, answers="Zipfian queries with repeats"),
        dict(name="zipf_skewdata", layout=layout("skewqty"), trace=trace("smoke_zipf_contained"), repeats=1, answers="skewed data"),
        dict(name="official_q6_random", layout=layout("random"), trace=trace("smoke_official_q6"), repeats=1, answers="weak case: wide predicates"),
        dict(name="official_q1_sorted", layout=layout("sorted"), trace=trace("smoke_official_q1"), repeats=1, answers="second template, weak case"),
        dict(name="zipf_q1_sorted", layout=layout("sorted"), trace=trace("smoke_zipf_q1"), repeats=1, answers="second template, selective"),
        dict(name="threshold100_official_q6_random", layout=layout("random"), trace=trace("smoke_official_q6"), repeats=1, methods=["PCC_INLINE"],
             baseline_of="official_q6_random", extra={"coverage-threshold": 1.0}, answers="threshold sensitivity"),
    ]
    for source, kind in (("zipf_contained_sorted", "sorted"), ("zipf_skewdata", "skewqty")):
        for fraction in (0.25, 0.5, 0.75):
            for label, w1, w2 in POLICIES:
                out.append(dict(name=f"budget{int(fraction * 100)}_{label}_{kind}", layout=layout(kind), trace=trace("smoke_zipf_contained"), repeats=1,
                                answers="several cache sizes", methods=["PCC_INLINE"], fraction_of=source, baseline_of=source,
                                extra={"capacity-fraction": fraction, "w1": w1, "w2": w2}))
    if heldout:
        # run once at the very end, never used to tune anything
        out.append(dict(name="heldout_mix_sorted", layout=layout("sorted"), trace=trace("heldout_mix"), answers="held-out check"))
    return out


def extra_cells(data, files, traces):
    # mixes on a layout where files read can fall, all methods; and the 10% budget, where policies differ most
    out = [dict(name=f"share_repeat{r}_skewdata", layout=f"{data}/skewqty_{files}", trace=f"{traces}/smoke_share_repeat{r}.jsonl",
                answers="gain beyond repeats where files read can fall") for r in (0, 30, 60)]
    for source, kind in (("zipf_contained_sorted", "sorted"), ("zipf_skewdata", "skewqty")):
        for label, w1, w2 in POLICIES:
            out.append(dict(name=f"budget10_{label}_{kind}", layout=f"{data}/{kind}_{files}", trace=f"{traces}/smoke_zipf_contained.jsonl", repeats=1,
                            answers="coverage against volume at a small budget", methods=["PCC_INLINE"], fraction_of=source, baseline_of=source,
                            extra={"capacity-fraction": 0.1, "w1": w1, "w2": w2}))
    return out


def table3_cells(data, traces, file_counts):
    # one 100-query run per file count: its first 10 and 50 queries give Table 3's other rows, so 3 runs cover 9 cells
    return [dict(name=f"table3_{n}", layout=f"{data}/random_{n}", trace=f"{traces}/paper_table3.jsonl", methods=["NO_CACHE", "NAIVE_CACHE", "PCC_INLINE"],
                 answers="Grisha's Table 3 grid") for n in file_counts]


def emr_conf(core_nodes):
    # fixed executors, so no method gains or loses workers between hits
    return {"spark.sql.shuffle.partitions": "64", "spark.dynamicAllocation.enabled": "false",
            "spark.executor.instances": str(core_nodes * 2), "spark.executor.cores": "4", "spark.executor.memory": "9g"}


LOCAL_DATA = "/work/eval/data/sf1"
LOCAL_TRACES = "/work/eval/traces"
base = dict(seed=20261030, repeats=3, methods=METHODS)


def local_repeats(items):
    # locally every comparison gets three repeats, since a local run costs nothing
    return [{k: v for k, v in c.items() if k != "repeats" or "budget" in c["name"] or "threshold" in c["name"]} for c in items]


def pick(items, names):
    return [dict(c) for c in items if c["name"] in names]


emr = dict(master="yarn", driver_memory="8g", jar="pcc-eval.jar", sync_to="AUTO")
plans = {
    "local": dict(base, timeout_s=1800, cells=local_repeats(cells(LOCAL_DATA, 100, LOCAL_TRACES, False))),
    "local_heldout": dict(base, timeout_s=1800, cells=[c for c in cells(LOCAL_DATA, 100, LOCAL_TRACES, True) if c["name"].startswith("heldout")]),
    "sim": dict(base, repeats=1, timeout_s=900, master="local-cluster[3,2,2500]", driver_memory="3g", jar="pcc-eval.jar", sync_to="AUTO",
                spark_conf={"spark.ui.enabled": "false", "spark.sql.shuffle.partitions": "12"},
                cells=pick(cells("s3://BUCKET/data", 100, "traces", False), ("paper_generator_seed1", "zipf_q1_sorted", "zipf_skewdata", "budget50_volume_skewqty"))),
    # the A/A cell gets two repeats, enough to set the noise floor for reading the full run
    "pilot": dict(base, repeats=1, timeout_s=1200, spark_conf=emr_conf(2), **emr,
                  cells=[dict(c, repeats=2) if c["name"] == "zipf_contained_sorted" else dict(c, repeats=1)
                         for c in table3_cells("s3://BUCKET/data", "traces", (1000,)) + pick(cells("s3://BUCKET/data", 1000, "traces", False),
                                                                                             ("zipf_contained_sorted", "zipf_q1_sorted", "budget50_volume_sorted"))]),
    # the grid agreed with Grisha: Table 3 at all three file counts, three repeats at 10,000 files; then Zipf and a bounded cache at 10,000 sorted files.
    # max_file_opens is the money guard: S3 bills per request, and 29 million opens at 4 requests each cost $46
    "full": dict(base, repeats=1, timeout_s=3600, spark_conf=emr_conf(9), max_file_opens=29_000_000, **emr,
                 cells=[dict(c, repeats=3 if c["name"] == "table3_10000" else 1)
                        for c in table3_cells("s3://BUCKET/data", "traces", (10000, 20000, 50000))
                        + pick(cells("s3://BUCKET/data", 10000, "traces", False),
                               ("zipf_contained_sorted", "budget25_coverage_sorted", "budget25_lru_sorted", "budget50_coverage_sorted", "budget50_lru_sorted"))]),
    # what the first full run lost when the account's spend limit stopped it after 7 runs, most valuable first.
    # 50,000 files reruns the one-scan method next to its baseline, so that ratio comes from one cluster.
    # No cache at 50,000 files needs about 55 minutes, hence the longer timeout. 13.5 million opens at 4.1 requests each cost $23
    "resume": dict(base, repeats=1, timeout_s=5400, spark_conf=emr_conf(9), max_file_opens=13_500_000, **emr,
                   cells=[dict(c, methods=["NO_CACHE", "PCC_INLINE"]) for c in table3_cells("s3://BUCKET/data", "traces", (50000,))]
                   + pick(cells("s3://BUCKET/data", 10000, "traces", False),
                          ("zipf_contained_sorted", "budget25_coverage_sorted", "budget25_lru_sorted", "budget50_coverage_sorted", "budget50_lru_sorted"))
                   + table3_cells("s3://BUCKET/data", "traces", (10000,))),
    "local_table3": dict(base, timeout_s=1800, cells=table3_cells(LOCAL_DATA, LOCAL_TRACES, (100,))),
    # same data in 1,000 and 10,000 files, so the file-count trend of Fig. 7 can be read locally
    "local_sf10": dict(base, timeout_s=3600, cells=table3_cells("/work/eval/data/sf10", LOCAL_TRACES, (1000, 10000))),
    # the Zipf workload at the pilot's size and at ten times the files, to set against the cloud runs
    "local_sf10_zipf": dict(base, timeout_s=3600, cells=[dict(name=f"zipf_sorted_{n}", layout=f"/work/eval/data/sf10/sorted_{n}", trace=f"{LOCAL_TRACES}/smoke_zipf_contained.jsonl",
                                                          answers="Zipf at 1,000 and 10,000 sorted files") for n in (1000, 10000)]),
    "local_aa_skew": dict(base, timeout_s=1800, cells=[dict(name="aa_skewdata", layout=f"{LOCAL_DATA}/skewqty_100", trace=f"{LOCAL_TRACES}/smoke_share_repeat0.jsonl",
                                                            methods=["NO_CACHE", "NO_CACHE@2"], answers="noise floor of the skewed mixes")]),
    # a separate batch, so the existing local results keep their commit; the two source cells set the budgets
    "local_extra": dict(base, timeout_s=1800, cells=[dict(c, methods=["NO_CACHE", "PCC_INLINE"], repeats=1) for c in cells(LOCAL_DATA, 100, LOCAL_TRACES, False)
                                                     if c["name"] in ("zipf_contained_sorted", "zipf_skewdata")] + extra_cells(LOCAL_DATA, 100, LOCAL_TRACES)),
}
os.makedirs("plans", exist_ok=True)
for name, plan in plans.items():
    with open(f"plans/{name}.json", "w") as f:
        json.dump(plan, f, indent=1)
print({k: (len(v["cells"]), sum(c.get("repeats", v["repeats"]) * len(c.get("methods", v["methods"])) for c in v["cells"])) for k, v in plans.items()})
