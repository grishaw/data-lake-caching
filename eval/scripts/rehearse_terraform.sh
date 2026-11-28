#!/usr/bin/env bash
# Full terraform apply, then destroy, against a local fake AWS (moto). No credentials and no call reaches AWS.
# Covers bucket, uploads, network, security groups and roles, and that destroy removes them. The EMR cluster itself is NOT
# created here, because moto cannot serve it to the provider. terraform test covers its settings; sim_cloud.sh covers its job.
# Usage: rehearse_terraform.sh <path to moto_server> <pilot|full>
set -euo pipefail
moto=$1; profile=$2
here=$(cd "$(dirname "$0")/.." && pwd)
port=19100
export ENDPOINT=http://127.0.0.1:$port NO_RETRY=1
export AWS_DEFAULT_REGION=eu-north-1
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
# same credential mechanism as cloud.sh, with a stand-in process that prints fake keys
creds=$(mktemp -d)
printf '#!/bin/sh\necho "{\\"Version\\":1,\\"AccessKeyId\\":\\"test\\",\\"SecretAccessKey\\":\\"test\\"}"\n' > "$creds/fake.sh"
chmod +x "$creds/fake.sh"
printf '[profile pcc-tf]\nregion = eu-north-1\ncredential_process = %s\n' "$creds/fake.sh" > "$creds/config"
export AWS_CONFIG_FILE="$creds/config" AWS_PROFILE=pcc-tf
"$moto" -H 127.0.0.1 -p $port > /tmp/pcc-moto.log 2>&1 &
pid=$!
trap 'kill $pid 2>/dev/null || true' EXIT
for _ in $(seq 1 40); do curl -s $ENDPOINT/moto-api/ >/dev/null && break; sleep 0.5; done
work=$(mktemp -d)
cp -R "$here"/infra/*.tf "$here/infra/profiles" "$work/"
cp -R "${BUNDLE_DIR:-$here/infra/.bundle}" "$work/.bundle"
cat > "$work/rehearsal_provider_override.tf" <<TF
provider "aws" {
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3         = "$ENDPOINT"
    ec2        = "$ENDPOINT"
    iam        = "$ENDPOINT"
    emr        = "$ENDPOINT"
    sts        = "$ENDPOINT"
  }
}

TF
cat > "$work/rehearsal_stand_in.tf" <<TF
# moto does not know this AWS managed policy, so the rehearsal alone attaches a stand-in
resource "aws_iam_policy" "rehearsal_stand_in" {
  name   = "rehearsal-stand-in"
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "ec2:Describe*", Resource = "*" }] })
}
TF
cat > "$work/rehearsal2_override.tf" <<TF
resource "aws_iam_role_policy_attachment" "emr_service" {
  policy_arn = aws_iam_policy.rehearsal_stand_in.arn
}

# moto does not serve bucket metrics
resource "aws_s3_bucket_metric" "requests" {
  count = 0
}

# moto never confirms lifecycle rules, so the provider would wait forever
resource "aws_s3_bucket_lifecycle_configuration" "run" {
  count = 0
}

# moto cannot serve EMR to this provider. The cluster is covered by terraform test and the step by sim_cloud.sh.
resource "aws_emr_cluster" "run" {
  count = 0
}

output "cluster_id" {
  value = "not-rehearsed"
}
TF
cd "$work"
terraform init -input=false -no-color > init.log
terraform apply -input=false -auto-approve -no-color -var-file="profiles/$profile.tfvars" > apply.log 2>&1 || { tail -30 apply.log; exit 1; }
tail -6 apply.log
cluster=$(terraform output -raw cluster_id); bucket=$(terraform output -raw bucket)
# the way cloud.sh reads the bucket, which also works after a failed apply
from_state=$(terraform state show -no-color aws_s3_bucket.run | sed -n 's/^ *bucket *= *"\(.*\)"$/\1/p' | head -1)
[ "$from_state" = "$bucket" ] || { echo "state lookup failed: [$from_state]"; exit 1; }
echo "cluster=$cluster bucket=$bucket"
aws --endpoint-url $ENDPOINT s3 ls "s3://$bucket/run/" | wc -l
aws --endpoint-url $ENDPOINT s3 cp "s3://$bucket/run/run.env" - | head -14
echo "--- during the run, the leftover check must find things:"
"$here/scripts/check_leftovers.sh" || true
terraform destroy -input=false -auto-approve -no-color -var-file="profiles/$profile.tfvars" > destroy.log 2>&1 || { tail -30 destroy.log; exit 1; }
tail -2 destroy.log
echo "--- after destroy:"
"$here/scripts/check_leftovers.sh"
echo "--- a refused listing must not read as an empty account:"
printf '#!/bin/sh\ncase "$*" in *get-caller-identity*) exit 0 ;; esac\nexit 254\n' > "$creds/aws"
chmod +x "$creds/aws"
rc=0; PATH="$creds:$PATH" "$here/scripts/check_leftovers.sh" || rc=$?
[ $rc = 2 ] || { echo "leftover check did not fail closed: exit $rc"; exit 1; }
rm -rf "$work"
