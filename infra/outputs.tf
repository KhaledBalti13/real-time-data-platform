output "s3_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "ecr_repos" {
  value = { for k, r in aws_ecr_repository.service : k => r.repository_url }
}
