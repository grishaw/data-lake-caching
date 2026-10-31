# One disposable EMR run. The cluster runs a single step, then terminates itself.
# Everything here is removed by `terraform destroy`; state stays local, so no state bucket is left behind.
terraform {
  required_version = ">= 1.7"
  required_providers {
    aws    = { source = "hashicorp/aws", version = "~> 5.70" }
    random = { source = "hashicorp/random", version = "~> 3.6" }
  }
}

provider "aws" {
  region = var.region
  # credentials come from the environment: cloud.sh exports them, because this provider version cannot read `aws login` profiles
  default_tags {
    tags = {
      Project    = "pcc-eval"
      Run        = var.run_name
      Disposable = "true"
      # required by AmazonEMRServicePolicy_v2 on the resources EMR touches
      for-use-with-amazon-emr-managed-policies = "true"
    }
  }
}

resource "random_id" "suffix" {
  byte_length = 4
}

locals {
  name   = "pcc-eval-${var.run_name}-${random_id.suffix.hex}"
  bucket = local.name
}

# Storage

resource "aws_s3_bucket" "run" {
  bucket        = local.bucket
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "run" {
  bucket                  = aws_s3_bucket.run.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "run" {
  bucket = aws_s3_bucket.run.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "run" {
  bucket = aws_s3_bucket.run.id
  rule {
    id     = "expire-everything"
    status = "Enabled"
    filter {
      prefix = ""
    }
    expiration {
      days = var.bucket_expiry_days
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

# Request counts for the final bill: S3 requests can cost as much as compute here.
resource "aws_s3_bucket_metric" "requests" {
  bucket = aws_s3_bucket.run.id
  name   = "EntireBucket"
}

resource "aws_s3_object" "bundle" {
  for_each    = fileset(var.bundle_dir, "**")
  bucket      = aws_s3_bucket.run.id
  key         = "run/${each.value}"
  source      = "${var.bundle_dir}/${each.value}"
  source_hash = filemd5("${var.bundle_dir}/${each.value}")
}

resource "aws_s3_object" "run_env" {
  bucket  = aws_s3_bucket.run.id
  key     = "run/run.env"
  content = <<-EOT
    export RUN_DIR=/mnt/pcc
    export BUCKET=${aws_s3_bucket.run.id}
    export OUT_URI=s3://${aws_s3_bucket.run.id}/results
    export DATA_URI=s3://${aws_s3_bucket.run.id}/data
    export STAGE_URI=s3://${aws_s3_bucket.run.id}/stage
    export SF=${var.scale_factor}
    export CHUNKS=${var.dbgen_chunks}
    export LAYOUTS=${var.layouts}
    export PLAN=plans/${var.plan_file}
    export ORIGINAL_CASES="${var.original_cases}"
    export ORIGINAL_REPS=${var.original_reps}
    export ORIGINAL_MAX_S=${var.original_max_seconds}
    export MASTER=yarn
    export DRIVER_MEMORY=8g
  EOT
}

# Network: own VPC, so nothing depends on or changes the account's default network

resource "aws_vpc" "run" {
  cidr_block           = "10.77.0.0/24"
  enable_dns_hostnames = true
}

resource "aws_internet_gateway" "run" {
  vpc_id = aws_vpc.run.id
}

resource "aws_subnet" "run" {
  vpc_id                  = aws_vpc.run.id
  cidr_block              = "10.77.0.0/24"
  availability_zone       = var.availability_zone
  map_public_ip_on_launch = true
}

resource "aws_route_table" "run" {
  vpc_id = aws_vpc.run.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.run.id
  }
}

resource "aws_route_table_association" "run" {
  subnet_id      = aws_subnet.run.id
  route_table_id = aws_route_table.run.id
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id          = aws_vpc.run.id
  service_name    = "com.amazonaws.${var.region}.s3"
  route_table_ids = [aws_route_table.run.id]
}

# EMR adds its own rules to these, so they must be revoked on delete or the destroy hangs.
resource "aws_security_group" "master" {
  name                   = "${local.name}-master"
  vpc_id                 = aws_vpc.run.id
  revoke_rules_on_delete = true
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  lifecycle {
    ignore_changes = [ingress, egress]
  }
}

resource "aws_security_group" "core" {
  name                   = "${local.name}-core"
  vpc_id                 = aws_vpc.run.id
  revoke_rules_on_delete = true
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  lifecycle {
    ignore_changes = [ingress, egress]
  }
}

# Roles, scoped to this run

data "aws_iam_policy_document" "emr_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["elasticmapreduce.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "ec2_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "emr_service" {
  name               = "${local.name}-service"
  assume_role_policy = data.aws_iam_policy_document.emr_assume.json
}

resource "aws_iam_role_policy_attachment" "emr_service" {
  role       = aws_iam_role.emr_service.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2"
}

resource "aws_iam_role_policy" "emr_pass_role" {
  name = "pass-instance-role"
  role = aws_iam_role.emr_service.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "iam:PassRole"
      Resource = aws_iam_role.instance.arn
    }]
  })
}

resource "aws_iam_role" "instance" {
  name               = "${local.name}-instance"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume.json
}

resource "aws_iam_role_policy" "instance_s3" {
  name = "run-bucket-only"
  role = aws_iam_role.instance.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads", "s3:GetBucketVersioning", "s3:ListBucketVersions"]
        Resource = aws_s3_bucket.run.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectTagging", "s3:PutObject", "s3:PutObjectTagging", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = "${aws_s3_bucket.run.arn}/*"
      }
    ]
  })
}

resource "aws_iam_instance_profile" "instance" {
  name = "${local.name}-instance"
  role = aws_iam_role.instance.name
}

# Cluster. Spending stops by itself: the step has a hard timeout, and the cluster ends when the step ends.

resource "aws_emr_cluster" "run" {
  name                              = local.name
  release_label                     = var.emr_release
  applications                      = ["Spark"]
  service_role                      = aws_iam_role.emr_service.arn
  log_uri                           = "s3://${aws_s3_bucket.run.id}/emr-logs/"
  keep_job_flow_alive_when_no_steps = false
  termination_protection            = false
  visible_to_all_users              = true

  ec2_attributes {
    subnet_id                         = aws_subnet.run.id
    instance_profile                  = aws_iam_instance_profile.instance.arn
    emr_managed_master_security_group = aws_security_group.master.id
    emr_managed_slave_security_group  = aws_security_group.core.id
  }

  master_instance_group {
    instance_type = var.instance_type
    ebs_config {
      size                 = var.ebs_gb
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  core_instance_group {
    instance_type  = var.instance_type
    instance_count = var.core_nodes
    ebs_config {
      size                 = var.ebs_gb
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  auto_termination_policy {
    idle_timeout = 900
  }

  step {
    name              = "pcc-eval"
    action_on_failure = "TERMINATE_CLUSTER"
    hadoop_jar_step {
      jar = "command-runner.jar"
      args = ["bash", "-c", join(" && ", [
        # the account allows one region, and the CLI on a node has no region of its own
        "export AWS_DEFAULT_REGION=${var.region}",
        "sudo mkdir -p /mnt/pcc && sudo chown hadoop /mnt/pcc",
        "aws s3 sync --only-show-errors s3://${aws_s3_bucket.run.id}/run/ /mnt/pcc/",
        "source /mnt/pcc/run.env",
        "timeout --kill-after=600 ${var.max_hours * 3600} bash /mnt/pcc/cloud_run.sh",
      ])]
    }
  }

  lifecycle {
    ignore_changes = [step]
  }

  depends_on = [
    aws_s3_object.bundle,
    aws_s3_object.run_env,
    aws_iam_role_policy_attachment.emr_service,
    aws_iam_role_policy.emr_pass_role,
    aws_iam_role_policy.instance_s3,
    aws_route_table_association.run,
    aws_vpc_endpoint.s3,
  ]
}
