#!/usr/bin/env bash
# Run on your Mac, in a terminal, from eval/:
#   ./scripts/cloud.sh pilot            up, wait, collect, destroy, prove nothing is left
#   ./scripts/cloud.sh full
#   ./scripts/cloud.sh resume full      a second cluster on the bucket and data a stopped run left; the profile's plan skips the runs already done
#   ./scripts/cloud.sh finish pilot     resume waiting and collecting, after a lost login or a closed terminal
#   ./scripts/cloud.sh destroy pilot    remove everything, after you have looked at a failed run
# Needs PROFILE (your AWS profile) and EXPECTED_ACCOUNT (its account ID) in the environment.
# Compute stops by itself, even if this script dies. Storage stays until destroy.
set -euo pipefail
: "${PROFILE:?Set PROFILE to your AWS profile}" "${EXPECTED_ACCOUNT:?Set EXPECTED_ACCOUNT to the AWS account ID}"
action=run
case "$1" in finish|destroy|resume) action=$1; shift ;; esac
profile_name=$1
here=$(cd "$(dirname "$0")/.." && pwd)
cd "$here/infra"
REGION=eu-north-1
# 118 million requests cost $47. With six hours of ten nodes that keeps a full run under $75
MAX_S3_REQUESTS=${MAX_S3_REQUESTS:-118000000}
export AWS_PAGER="" AWS_REGION=$REGION AWS_DEFAULT_REGION=$REGION
# This provider cannot read `aws login` profiles, and an exported token can expire mid-apply.
# A private config file with credential_process refreshes credentials on demand, and leaves ~/.aws/config untouched.
cat > .aws-config <<CONF
[profile pcc-tf]
region = $REGION
credential_process = /usr/bin/env AWS_CONFIG_FILE=$HOME/.aws/config aws configure export-credentials --profile $PROFILE --format process
CONF
export AWS_CONFIG_FILE="$PWD/.aws-config" AWS_PROFILE=pcc-tf
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
tf_vars=(-var-file="profiles/$profile_name.tfvars")
stopped() { echo; echo "STOPPED. Compute ends by itself. To continue: ./scripts/cloud.sh finish $profile_name. To remove everything: ./scripts/cloud.sh destroy $profile_name"; }
trap stopped ERR

remove_everything() {
  terraform destroy -input=false -auto-approve "${tf_vars[@]}"
  trap - ERR
  ../scripts/check_leftovers.sh
}

if [ "$action" = destroy ]; then
  remove_everything
  exit 0
fi

state_value() { terraform state show -no-color "$1" | sed -n "s/^ *$2 *= *\"\(.*\)\"$/\1/p" | head -1; }

if [ "$action" != finish ]; then
  [ -f .bundle/GIT_SHA ] || { echo "No bundle. Run scripts/bundle.sh in the container first."; exit 1; }
  [ "$(cat .bundle/GIT_SHA)" = "$(git rev-parse HEAD)" ] || { echo "The bundle is not from this commit. Rerun scripts/bundle.sh."; exit 1; }
  terraform init -input=false
  NODES=$(($(sed -n 's/^core_nodes *= *//p' "profiles/$profile_name.tfvars") + 1))
  if [ "$action" = run ]; then
    [ -z "$(terraform state list 2>/dev/null)" ] || { echo "Terraform state is not empty. Run finish, resume or destroy first."; exit 1; }
    NODES=$NODES ../scripts/preflight.sh
    terraform apply -input=false "${tf_vars[@]}"
  else
    bucket=$(state_value aws_s3_bucket.run bucket)
    NODES=$NODES ../scripts/preflight.sh
    terraform plan -input=false "${tf_vars[@]}" -out=.resume.tfplan
    # the bucket holds the data and the first run's results: stop if this plan would touch it
    if terraform show -no-color .resume.tfplan | grep -E "aws_s3_bucket.run (must|will) be (replaced|destroyed)"; then echo "This plan would delete the bucket. Nothing was changed."; exit 1; fi
    # the stopped run's results move aside once, so the two runs never share a results directory
    aws s3 ls "s3://$bucket/results_first_run/" >/dev/null 2>&1 || aws s3 mv --recursive --only-show-errors "s3://$bucket/results" "s3://$bucket/results_first_run"
    terraform apply -input=false .resume.tfplan
  fi
fi
cluster=$(state_value aws_emr_cluster.run id)
bucket=$(state_value aws_s3_bucket.run bucket)
started=$(aws emr describe-cluster --region $REGION --cluster-id "$cluster" --query Cluster.Status.Timeline.CreationDateTime --output text)
echo "Waiting for cluster $cluster to end by itself. Safe to close: compute does not depend on this script."
while :; do
  cluster_state=$(aws emr describe-cluster --region $REGION --cluster-id "$cluster" --query Cluster.Status.State --output text) \
    || { echo "AWS call failed. Run: aws login --profile $PROFILE, then ./scripts/cloud.sh finish $profile_name"; exit 1; }
  case "$cluster_state" in TERMINATED*) break ;; esac
  # second money guard: the cluster counts file opens, only CloudWatch counts the requests S3 bills for
  requests=$(aws cloudwatch get-metric-statistics --region $REGION --namespace AWS/S3 --metric-name AllRequests --start-time "$started" --end-time "$(date -u +%FT%TZ)" \
    --period 43200 --statistics Sum --dimensions Name=BucketName,Value="$bucket" Name=FilterId,Value=EntireBucket --query 'sum(Datapoints[].Sum)' --output text 2>/dev/null | cut -d. -f1) || requests=0
  case "$requests" in ''|*[!0-9]*) requests=0 ;; esac
  if [ "$requests" -gt "$MAX_S3_REQUESTS" ]; then
    echo "S3 requests reached $requests, over the limit of $MAX_S3_REQUESTS. Terminating the cluster."
    aws emr terminate-clusters --region $REGION --cluster-ids "$cluster"
  fi
  sleep 120
done
echo "Cluster finished: $cluster_state"
out="../results/cloud_$profile_name"
mkdir -p "$out"
aws s3 sync --only-show-errors "s3://$bucket/results" "$out/"
aws s3 sync --only-show-errors "s3://$bucket/emr-logs" "$out/emr-logs/"
aws emr describe-cluster --region $REGION --cluster-id "$cluster" > "$out/cluster.json"
echo "Waiting 15 minutes for S3 request metrics to arrive..."
sleep 900
for metric in AllRequests GetRequests HeadRequests ListRequests PutRequests; do
  aws cloudwatch get-metric-statistics --region $REGION --namespace AWS/S3 --metric-name $metric --start-time "$started" --end-time "$(date -u +%FT%TZ)" \
    --period 60 --statistics Sum --dimensions Name=BucketName,Value="$bucket" Name=FilterId,Value=EntireBucket > "$out/s3_$metric.json" \
    || echo "Could not read $metric. Use the AWS bill instead."
done
if [ "$cluster_state" != TERMINATED ] || ! grep -q " done$" "$out/progress.log"; then
  echo "The job did not finish cleanly ($cluster_state). Compute has stopped and the bucket is KEPT so nothing is lost."
  echo "Read $out/progress.log. A time limit also ends here: results so far are in $out."
  echo "When ready: ./scripts/cloud.sh destroy $profile_name"
  exit 1
fi
remove_everything
