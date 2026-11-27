#!/usr/bin/env bash
# Lists anything from this project still in the account. Exit 1 if something remains.
# Terminated EMR clusters stay listed by AWS for a while, cost nothing and cannot be deleted, so they are ignored.
export AWS_PAGER=""
REGION=eu-north-1
aws() { command aws ${ENDPOINT:+--endpoint-url $ENDPOINT} "$@"; }
# a refused listing would otherwise look like an empty account
refused() { echo "CHECK FAILED: AWS refused a listing, so leftovers cannot be ruled out"; exit 2; }
scan() {
  left=0
  # expired credentials would otherwise look like an empty account
  aws sts get-caller-identity >/dev/null || { echo "CHECK FAILED: not signed in"; exit 2; }
  # asked from EC2 directly: the tagging API went on listing deleted volumes and terminated instances for over ten minutes
  volumes=$(aws ec2 describe-volumes --region $REGION --filters Name=tag:Project,Values=pcc-eval --query 'Volumes[].VolumeId' --output text) || refused
  [ -n "$volumes" ] && { echo "Volumes: $volumes"; left=1; }
  interfaces=$(aws ec2 describe-network-interfaces --region $REGION --filters Name=tag:Project,Values=pcc-eval --query 'NetworkInterfaces[].NetworkInterfaceId' --output text) || refused
  [ -n "$interfaces" ] && { echo "Network interfaces: $interfaces"; left=1; }
  endpoints=$(aws ec2 describe-vpc-endpoints --region $REGION --filters Name=tag:Project,Values=pcc-eval --query 'VpcEndpoints[].VpcEndpointId' --output text) || refused
  [ -n "$endpoints" ] && { echo "VPC endpoints: $endpoints"; left=1; }
  running=$(aws emr list-clusters --region $REGION --active --query "Clusters[?starts_with(Name,'pcc-eval')].Id" --output text) || refused
  [ -n "$running" ] && { echo "Active clusters: $running"; left=1; }
  instances=$(aws ec2 describe-instances --region $REGION --filters Name=tag:Project,Values=pcc-eval \
    Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].InstanceId' --output text) || refused
  [ -n "$instances" ] && { echo "Instances: $instances"; left=1; }
  buckets=$(aws s3api list-buckets --query "Buckets[?starts_with(Name,'pcc-eval')].Name" --output text) || refused
  [ -n "$buckets" ] && { echo "Buckets: $buckets"; left=1; }
  roles=$(aws iam list-roles --query "Roles[?starts_with(RoleName,'pcc-eval')].RoleName" --output text) || refused
  [ -n "$roles" ] && { echo "Roles: $roles"; left=1; }
  profiles=$(aws iam list-instance-profiles --query "InstanceProfiles[?starts_with(InstanceProfileName,'pcc-eval')].InstanceProfileName" --output text) || refused
  [ -n "$profiles" ] && { echo "Instance profiles: $profiles"; left=1; }
  vpcs=$(aws ec2 describe-vpcs --region $REGION --filters Name=tag:Project,Values=pcc-eval --query 'Vpcs[].VpcId' --output text) || refused
  [ -n "$vpcs" ] && { echo "VPCs: $vpcs"; left=1; }
  return $left
}
scan && { echo "No leftovers found."; exit 0; }
if [ -n "${NO_RETRY:-}" ]; then echo "LEFTOVERS FOUND"; exit 1; fi
# the tagging API lags behind real deletions
echo "Checking again in 10 minutes, because AWS listings lag..."
sleep 600
scan && { echo "No leftovers found."; exit 0; }
echo "LEFTOVERS FOUND"
exit 1
