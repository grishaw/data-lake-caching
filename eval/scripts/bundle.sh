#!/usr/bin/env bash
# Collects what the cloud job needs into infra/.bundle. Inside the container, after build.sh.
set -eu
b=/work/eval/infra/.bundle
cd /work/eval && python3 scripts/gen_traces.py && python3 scripts/gen_plans.py
rm -rf "$b" && mkdir -p "$b/traces" "$b/plans"
cp /work/eval/target/pcc-eval.jar /work-original-build/caching-1.0-SNAPSHOT.jar "$b/"
cp /opt/tpch-dbgen/dbgen /opt/tpch-dbgen/dists.dss "$b/"
cp /work/eval/scripts/cloud_run.sh /work/eval/scripts/run_matrix.py /work/eval/scripts/analyze.py "$b/"
cp /work/eval/traces/*.jsonl "$b/traces/"
cp /work/eval/plans/*.json "$b/plans/"
cd /work
[ -z "$(git -c safe.directory='*' status --porcelain -- eval/src eval/scripts src)" ] || { echo "Commit first: the bundle must match a commit"; exit 1; }
git -c safe.directory='*' rev-parse HEAD > "$b/GIT_SHA"
(cd "$b" && sha256sum $(find . -type f ! -name MANIFEST.sha256 | sort)) > "$b/MANIFEST.sha256"
du -sh "$b"
