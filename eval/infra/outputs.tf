output "bucket" {
  value = aws_s3_bucket.run.id
}

output "cluster_id" {
  value = aws_emr_cluster.run.id
}
