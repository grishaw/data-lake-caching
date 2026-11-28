# Offline checks with a mocked provider. No credentials and no AWS calls.
mock_provider "aws" {
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
}

variables {
  run_name       = "test"
  core_nodes     = 2
  max_hours      = 2
  scale_factor   = 10
  dbgen_chunks   = 8
  layouts        = "1000"
  plan_file      = "pilot.json"
  original_cases = "1000:10:500"
  original_reps  = 1
  original_max_seconds = 600
  bundle_dir     = "tests/empty_bundle"
}

run "cluster_stops_itself" {
  command = apply
  assert {
    condition     = aws_emr_cluster.run.keep_job_flow_alive_when_no_steps == false
    error_message = "cluster must end when the step ends"
  }
  assert {
    condition     = aws_emr_cluster.run.termination_protection == false
    error_message = "termination protection would block cleanup"
  }
  assert {
    condition     = aws_emr_cluster.run.auto_termination_policy[0].idle_timeout == 900
    error_message = "idle termination must stay on"
  }
  assert {
    condition     = strcontains(join(" ", aws_emr_cluster.run.step[0].hadoop_jar_step[0].args), "timeout --kill-after=600 7200")
    error_message = "step must carry the hard timeout"
  }
  assert {
    condition     = aws_emr_cluster.run.step[0].action_on_failure == "TERMINATE_CLUSTER"
    error_message = "a failed step must end the cluster"
  }
}

run "storage_is_private_and_disposable" {
  command = apply
  assert {
    condition     = aws_s3_bucket.run.force_destroy == true
    error_message = "destroy must empty the bucket"
  }
  assert {
    condition = (aws_s3_bucket_public_access_block.run.block_public_acls && aws_s3_bucket_public_access_block.run.block_public_policy
    && aws_s3_bucket_public_access_block.run.ignore_public_acls && aws_s3_bucket_public_access_block.run.restrict_public_buckets)
    error_message = "bucket must block public access"
  }
}

run "security_groups_can_be_deleted" {
  command = apply
  assert {
    condition     = aws_security_group.master.revoke_rules_on_delete && aws_security_group.core.revoke_rules_on_delete
    error_message = "EMR-added rules would block destroy"
  }
  assert {
    condition     = length(aws_security_group.master.ingress) == 0
    error_message = "no public ingress"
  }
}

run "node_commands_stay_in_the_allowed_region" {
  command = apply
  assert {
    condition     = strcontains(aws_emr_cluster.run.step[0].hadoop_jar_step[0].args[2], "export AWS_DEFAULT_REGION=eu-north-1")
    error_message = "without a region the CLI on a node leaves the only region the account allows"
  }
}

run "rejects_unbounded_time" {
  command = plan
  variables {
    max_hours = 48
  }
  expect_failures = [var.max_hours]
}
