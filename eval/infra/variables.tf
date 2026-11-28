variable "region" {
  type    = string
  default = "eu-north-1"
}

variable "availability_zone" {
  type    = string
  default = "eu-north-1a"
}

variable "run_name" {
  type = string
}

variable "emr_release" {
  type    = string
  default = "emr-6.10.1"
}

variable "instance_type" {
  type    = string
  default = "m6g.2xlarge"
}

variable "core_nodes" {
  description = "Core nodes. The master is one more node."
  type        = number
}

variable "ebs_gb" {
  type    = number
  default = 128
}

variable "max_hours" {
  description = "Hard timeout of the step. The cluster terminates when it ends, so this bounds compute spend."
  type        = number
  validation {
    condition     = var.max_hours > 0 && var.max_hours <= 24
    error_message = "max_hours must be between 0 and 24."
  }
}

variable "bucket_expiry_days" {
  type    = number
  default = 30
}

variable "bundle_dir" {
  type    = string
  default = ".bundle"
}

variable "scale_factor" {
  type = number
}

variable "dbgen_chunks" {
  type = number
}

variable "layouts" {
  description = "Comma-separated file counts."
  type        = string
}

variable "plan_file" {
  type = string
}

variable "original_cases" {
  description = "Space-separated files:queries:threshold cases for the unchanged original code."
  type        = string
}

variable "original_reps" {
  type = number
}

variable "original_max_seconds" {
  description = "Time limit for the whole unchanged-original stage."
  type        = number
}
