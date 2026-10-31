#!/usr/bin/env bash
# The whole cloud job, run as one EMR step. sim_cloud.sh runs this same file against a local S3 server.
# Order protects what matters if time runs out: first repeat of everything, then the unchanged original, then the other repeats.
# Required: RUN_DIR OUT_URI DATA_URI STAGE_URI SF CHUNKS LAYOUTS PLAN ORIGINAL_CASES ORIGINAL_REPS ORIGINAL_MAX_S MASTER DRIVER_MEMORY
set -uo pipefail
cd "$RUN_DIR"
RESULTS="$RUN_DIR/results"
mkdir -p "$RESULTS/stage_a_original"
# versions and cluster facts for the record; failures here are harmless
{ echo "date: $(date -u +%FT%TZ)"; python3 --version; aws --version; spark-submit --version 2>&1 | grep -E "version|Branch" | head -4; cat /mnt/var/lib/info/job-flow.json 2>/dev/null; cat GIT_SHA; } > "$RESULTS/cluster_facts.txt" 2>&1 || true
sha256sum -c MANIFEST.sha256 > "$RESULTS/bundle_check.txt" 2>&1 || { echo "bundle does not match its manifest"; exit 1; }
sync_out() { aws s3 sync --only-show-errors "$RESULTS" "$OUT_URI/"; }
log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$RESULTS/progress.log"; }
final() {
  python3 analyze.py "$RESULTS/stage_bc" "$PLAN" --reference > "$RESULTS/analyze.log" 2>&1
  checked=$?
  log "answer check exit $checked"
  return $checked
}
trap 'code=$?; log "exit status $code"; sync_out; exit $code' EXIT
# timeout sends TERM; turning it into a normal exit lets the sync above run
trap 'log "stopped by timeout"; final || true; exit 143' TERM

log "stage 0: data"
if ! aws s3 ls "${DATA_URI}/_READY" >/dev/null 2>&1; then
  spark-submit --master "$MASTER" --deploy-mode client --driver-memory "$DRIVER_MEMORY" --files dbgen,dists.dss \
    --class cloud.PrepareData pcc-eval.jar "$SF" "$CHUNKS" "$STAGE_URI" "$DATA_URI" "$LAYOUTS" > "$RESULTS/prepare_data.log" 2>&1 \
    || { log "data preparation failed"; exit 1; }
  aws s3 rm --recursive --only-show-errors "$STAGE_URI/"
  : | aws s3 cp --only-show-errors - "${DATA_URI}/_READY"
fi
sync_out

log "controlled runner, first repeat"
python3 run_matrix.py "$PLAN" "$RESULTS/stage_bc" 0 2>&1 | tee -a "$RESULTS/matrix.log"
rc=${PIPESTATUS[0]}
[ "$rc" = 0 ] || { log "matrix failed with $rc"; exit "$rc"; }

log "stage A: unchanged original code, at most $ORIGINAL_MAX_S seconds"
# ORIGINAL_CASES: space-separated files:queries:threshold, e.g. 10000:100:5000. Spark settings stay at EMR defaults, as in the paper.
started=$SECONDS
for case in $ORIGINAL_CASES; do
  left=$((ORIGINAL_MAX_S - (SECONDS - started)))
  [ "$left" -gt 0 ] || { log "stage A out of time before case $case"; break; }
  IFS=: read -r files queries threshold <<< "$case"
  dir="$RESULTS/stage_a_original/files${files}_queries${queries}"
  mkdir -p "$dir"
  timeout --foreground --kill-after=30 "$left" spark-submit --master "$MASTER" --deploy-mode client --driver-memory "$DRIVER_MEMORY" --class cloud.Benchmark caching-1.0-SNAPSHOT.jar \
    "$DATA_URI/random_$files" "$queries" "$threshold" "$ORIGINAL_REPS" "${ORIGINAL_QTY_MAX:-50}" "${ORIGINAL_DISC_MAX:-1}" \
    > "$dir/stdout.log" 2> "$dir/stderr.log"
  echo $? > "$dir/exit_code.txt"
  log "stage A case $case exit $(cat "$dir/exit_code.txt")"
  sync_out
done

log "controlled runner, remaining repeats"
python3 run_matrix.py "$PLAN" "$RESULTS/stage_bc" 2>&1 | tee -a "$RESULTS/matrix.log"
rc=${PIPESTATUS[0]}
[ "$rc" = 0 ] || { log "matrix failed with $rc"; exit "$rc"; }
final || exit 1
log "done"
