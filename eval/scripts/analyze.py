#!/usr/bin/env python3
"""Checks every answer and summarises a results directory. Exits 1 if anything is wrong or missing.

Usage: analyze.py <results dir> <plan.json>
Every method must agree with NO_CACHE query by query, and coverage must agree across methods.
A method's time is the sum over its queries. The time after its first 10 and 50 queries is next to it.
"""
import json
import pathlib
import statistics as st
import sys
from decimal import Decimal

SUM_REL_TOL = Decimal("1e-12")
SUM_ABS_TOL = Decimal("1e-6")
results = pathlib.Path(sys.argv[1])
plan = json.load(open(sys.argv[2]))
problems = dict(mismatches=[], failed_runs=[], missing_runs=[], short_runs=[], hit_disagreement=[], identity_mismatch=[], skipped_runs=[])


def load_jsonl(path):
    return [json.loads(x) for x in open(path) if x.strip()]


def same_sum(a, b):
    if a is None or b is None:
        return a is None and b is None
    a, b = Decimal(a), Decimal(b)
    return abs(a - b) <= max(SUM_ABS_TOL, abs(b) * SUM_REL_TOL)


def seconds(reps, n=None):
    return st.mean(sum(q["workload_ns"] for q in r["queries"][:n]) for r in reps) / 1e9


summary = dict(cells=[], identity=json.load(open(results / "identity.json")) if (results / "identity.json").exists() else None)
loaded = {}
covers = {}
for cell in plan["cells"]:
    trace_len = sum(1 for x in open(cell["trace"]) if x.strip())
    methods = cell.get("methods", plan["methods"])
    repeats = cell.get("repeats", plan["repeats"])
    runs = {}
    for label in methods:
        for rep in range(repeats):
            d = results / cell["name"] / label / f"rep{rep}"
            where = dict(cell=cell["name"], method=label, rep=rep)
            if not (d / "run.json").exists():
                problems["missing_runs"].append(where)
                continue
            info = json.load(open(d / "run.json"))
            if summary["identity"]:
                args = info.get("args", {})
                if (args.get("git-sha"), args.get("jar-sha256"), args.get("plan-sha256")) != (
                        summary["identity"]["git_sha"], summary["identity"]["jar_sha256"], summary["identity"]["plan_sha256"]) and info.get("status") == "completed":
                    problems["identity_mismatch"].append(where)
            if info.get("status") != "completed":
                problems["failed_runs"].append(dict(where, status=info.get("status"), error=info.get("error")))
                continue
            qs = load_jsonl(d / "queries.jsonl")
            if len(qs) != trace_len:
                problems["short_runs"].append(dict(where, rows=len(qs), expected=trace_len))
                continue
            runs.setdefault(label, []).append(dict(info=info, queries=qs))
    loaded[cell["name"]] = runs
    # every run of every method answers every query correctly, or it is reported
    reference = None
    source = runs.get("NO_CACHE") or loaded.get(cell.get("baseline_of"), {}).get("NO_CACHE")
    if source:
        reference = source[0]["queries"]
    # a cell with no NO_CACHE run of its own and no baseline cell is timed only: its answers are not checked here
    elif "NO_CACHE" in methods or cell.get("baseline_of"):
        problems["missing_runs"].append(dict(cell=cell["name"], method="NO_CACHE reference"))
    cover_seen = covers.setdefault((cell["layout"], cell["trace"]), {})
    for label, reps in runs.items():
        for k, run in enumerate(reps):
            for i, q in enumerate(run["queries"]):
                want = dict(count=reference[i]["result_count"], sum=reference[i]["result_sum"],
                            groups={g: [int(v[0]), str(v[1])] for g, v in reference[i].get("result_groups", {}).items()}) if reference else None
                bad = want is not None and (q["result_count"] != want["count"] or not same_sum(q["result_sum"], want["sum"]))
                groups = want["groups"] if want else {}
                if q.get("result_groups") or groups:
                    for g, value in q["result_groups"].items():
                        bad = bad or g not in groups or int(value[0]) != groups[g][0] or not same_sum(str(value[1]), groups[g][1])
                    bad = bad or set(q["result_groups"]) != set(groups)
                if q["coverage_size"] >= 0:
                    seen = cover_seen.setdefault(q["seq"], q["coverage_sha256"])
                    bad = bad or seen != q["coverage_sha256"]
                elif label in ("PCC", "PCC_INLINE", "EXACT_FILE"):
                    # no coverage is fine only for an exact hit, or a hit on an empty entry that read nothing
                    bad = bad or not (q["hit_type"] == "EXACT" or (q["hit_type"] == "CONTAINED" and q["files_planned"] == 0))
                if bad:
                    problems["mismatches"].append(dict(cell=cell["name"], method=label, rep=k, seq=q["seq"], got=[q["result_count"], q["result_sum"], q["coverage_size"]]))
        # cache behaviour is deterministic, so repeats must agree exactly
        hits = {tuple(q["hit_type"] for q in r["queries"]) for r in reps}
        if len(hits) > 1:
            problems["hit_disagreement"].append(dict(cell=cell["name"], method=label))
    # the two PCC methods share cache rules, so with the same budget they must hit the same queries
    if "PCC" in runs and "PCC_INLINE" in runs and [q["hit_type"] for q in runs["PCC"][0]["queries"]] != [q["hit_type"] for q in runs["PCC_INLINE"][0]["queries"]]:
        problems["hit_disagreement"].append(dict(cell=cell["name"], method="PCC against PCC_INLINE"))

    # offline optimal: the files that really hold matching rows, the fewest any file-level cache could read
    tight = list({q["seq"]: q["coverage_size"] for reps in runs.values() for r in reps for q in r["queries"] if q["coverage_size"] >= 0}.values())
    optimal_files = round(st.mean(tight), 1) if len(tight) == trace_len else None

    base = source or []
    for label, reps in runs.items():
        qs = reps[0]["queries"]
        summary["cells"].append(dict(
            cell=cell["name"], method=label, first_10_s=round(seconds(reps, 10), 1), first_50_s=round(seconds(reps, 50), 1), all_s=round(seconds(reps), 1),
            improvement_pct=round(100 * (1 - seconds(reps) / seconds(base)), 1) if base and label != "NO_CACHE" else None,
            hit_pct=round(100 * sum(q["hit_type"] in ("EXACT", "CONTAINED") for q in qs) / len(qs)),
            mean_files_planned=round(st.mean(q["files_planned"] for q in qs), 1), optimal_files=optimal_files,
            cache_mb=round(qs[-1]["cache_bytes"] / 2**20, 1), cache_memory_mb=round(qs[-1]["cache_heap_bytes"] / 2**20, 1),
        ))

schedule = results / "schedule.jsonl"
if schedule.exists():
    for rec in load_jsonl(schedule):
        if rec.get("skipped"):
            problems["skipped_runs"].append(rec)

summary["problems"] = {k: len(v) for k, v in problems.items()}
summary["problem_details"] = {k: v[:20] for k, v in problems.items() if v}
json.dump(summary, open(results / "summary.json", "w"), indent=1)

with open(results / "summary.md", "w") as f:
    columns = list(summary["cells"][0]) if summary["cells"] else []
    f.write("| " + " | ".join(columns) + " |\n|" + "---|" * len(columns) + "\n")
    for c in summary["cells"]:
        f.write("| " + " | ".join(str(c[k]) for k in columns) + " |\n")
    f.write(f"\nProblems: {summary['problems']}\nProblem details: {summary['problem_details']}\nIdentity: {summary['identity']}\n")
print(open(results / "summary.md").read()[-600:])
sys.exit(1 if any(problems.values()) else 0)
