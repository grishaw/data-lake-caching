#!/usr/bin/env bash
# Read-only checks before anything is created. Run on your Mac. Exit 1 stops cloud.sh before spending anything.
set -o pipefail
export AWS_PAGER=""
REGION=${REGION:-eu-north-1}
AZ=${AZ:-eu-north-1a}
TYPE=m6g.2xlarge
RELEASE=emr-6.10.1
NODES=${NODES:-10}
ok=1
refused() { echo "AWS refused a read, so this check cannot pass. Is $REGION allowed for this account?"; exit 1; }
EXPECTED_ACCOUNT=${EXPECTED_ACCOUNT:?Set EXPECTED_ACCOUNT to the AWS account ID}
account=$(aws ${ENDPOINT:+--endpoint-url $ENDPOINT} sts get-caller-identity --query Account --output text) || { echo "Not signed in. Run: aws login"; exit 1; }
[ "$account" = "$EXPECTED_ACCOUNT" ] || { echo "Signed in to $account, expected $EXPECTED_ACCOUNT"; exit 1; }
aws ${ENDPOINT:+--endpoint-url $ENDPOINT} emr describe-release-label --region $REGION --release-label $RELEASE --query 'Applications[?Name==`Spark`].Version' --output text \
  || { echo "EMR release $RELEASE is not available"; ok=0; }
offered=$(aws ${ENDPOINT:+--endpoint-url $ENDPOINT} ec2 describe-instance-type-offerings --region $REGION --location-type availability-zone \
  --filters Name=location,Values=$AZ Name=instance-type,Values=$TYPE --query 'InstanceTypeOfferings[].InstanceType' --output text) || refused
[ "$offered" = "$TYPE" ] || { echo "$TYPE is not offered in $AZ. Pick another AZ in infra/variables.tf"; ok=0; }
quota=$(aws ${ENDPOINT:+--endpoint-url $ENDPOINT} service-quotas get-service-quota --region $REGION --service-code ec2 --quota-code L-1216C47A --query Quota.Value --output text 2>/dev/null || echo unknown)
need=$((NODES * 8))
used=$(aws ${ENDPOINT:+--endpoint-url $ENDPOINT} ec2 describe-instances --region $REGION --filters Name=instance-state-name,Values=running,pending \
  --query 'Reservations[].Instances[].CpuOptions' --output json | python3 -c 'import json,sys; print(sum(c["CoreCount"] * c["ThreadsPerCore"] for c in json.load(sys.stdin)))') || refused
echo "On-demand vCPU quota: $quota. vCPUs running now: $used. This run needs $need."
vpc_quota=$(aws ${ENDPOINT:+--endpoint-url $ENDPOINT} service-quotas get-service-quota --region $REGION --service-code vpc --quota-code L-F678F1CE --query Quota.Value --output text 2>/dev/null || echo 5)
vpcs=$(aws ${ENDPOINT:+--endpoint-url $ENDPOINT} ec2 describe-vpcs --region $REGION --query 'length(Vpcs)' --output text) || refused
[ "$vpcs" -lt "${vpc_quota%.*}" ] || { echo "No room for one more VPC: $vpcs of ${vpc_quota%.*}"; ok=0; }
if [ "$quota" != unknown ] && [ $(( ${quota%.*} - ${used%.*} )) -lt "$need" ]; then echo "Not enough free vCPU quota. Ask for more in Service Quotas: code L-1216C47A, region $REGION"; ok=0; fi
supported=$(aws ${ENDPOINT:+--endpoint-url $ENDPOINT} emr list-supported-instance-types --region $REGION --release-label $RELEASE \
  --query "SupportedInstanceTypes[?Type=='$TYPE'].Type" --output text) || refused
[ "$supported" = "$TYPE" ] || { echo "$TYPE is not supported on $RELEASE"; ok=0; }
active=$(aws ${ENDPOINT:+--endpoint-url $ENDPOINT} emr list-clusters --region $REGION --active --query "Clusters[?starts_with(Name,'pcc-eval')].Id" --output text) || refused
[ -z "$active" ] || { echo "A pcc-eval cluster is already active: $active"; ok=0; }
[ $ok = 1 ] && echo "Preflight passed." || { echo "Preflight failed."; exit 1; }
