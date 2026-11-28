#!/usr/bin/env bash
# Simulates the whole cloud job on this machine: same cloud_run.sh, same bundle, S3 commands against a local S3 server,
# three executor JVMs instead of EMR nodes. It proves the job's wiring, not cloud performance.
# Differences from EMR: s3a instead of EMRFS, Spark standalone local-cluster instead of YARN.
set -eu
pgrep -f moto_server >/dev/null || { moto_server -H 127.0.0.1 -p 19000 > /tmp/moto.log 2>&1 & sleep 3; }
export AWS_ENDPOINT_URL=http://127.0.0.1:19000 AWS_ACCESS_KEY_ID=localtest AWS_SECRET_ACCESS_KEY=localtest-only AWS_DEFAULT_REGION=us-east-1
export BUCKET=pcc-sim
RUN_DIR=/tmp/simrun
rm -rf "$RUN_DIR" /tmp/sim-conf && mkdir -p "$RUN_DIR" /tmp/sim-conf
cat > /tmp/sim-conf/spark-defaults.conf <<CONF
spark.hadoop.fs.s3.impl org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.endpoint $AWS_ENDPOINT_URL
spark.hadoop.fs.s3a.path.style.access true
spark.hadoop.fs.s3a.connection.ssl.enabled false
spark.hadoop.fs.s3a.access.key localtest
spark.hadoop.fs.s3a.secret.key localtest-only
CONF
export SPARK_CONF_DIR=/tmp/sim-conf
aws s3 mb "s3://$BUCKET" 2>/dev/null || true
aws s3 rm --recursive --only-show-errors "s3://$BUCKET/" || true
aws s3 sync --only-show-errors /work/eval/infra/.bundle "s3://$BUCKET/run/"
aws s3 sync --only-show-errors "s3://$BUCKET/run/" "$RUN_DIR/"
# same variables Terraform writes into run.env, at a small scale
export RUN_DIR OUT_URI="s3://$BUCKET/results" DATA_URI="s3://$BUCKET/data" STAGE_URI="s3://$BUCKET/stage"
export SF=1 CHUNKS=4 LAYOUTS="random:100,sorted:100,skewqty:100" PLAN=plans/sim.json
export ORIGINAL_CASES="100:2:50 100:3:50 100:4:50" ORIGINAL_REPS=1 ORIGINAL_MAX_S=420
export MASTER="local-cluster[3,2,2500]" DRIVER_MEMORY=3g
set +e
timeout --kill-after=120 "${SIM_TIMEOUT:-3600}" bash "$RUN_DIR/cloud_run.sh"
code=$?
set -e
out=/work/eval/results/${SIM_NAME:-sim_cloud}
rm -rf "$out" && mkdir -p "$out"
aws s3 sync --only-show-errors "s3://$BUCKET/results" "$out/"
echo "cloud_run exit $code; results in $out"
