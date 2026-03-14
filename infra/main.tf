terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

resource "aws_s3_bucket" "lake" {
  bucket = "${var.project_name}-lake"
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

locals {
  services = ["producer", "consumer", "cleaner", "aggregator", "ui"]
}

resource "aws_ecr_repository" "service" {
  for_each = toset(local.services)
  name     = "${var.project_name}/${each.value}"
  image_scanning_configuration {
    scan_on_push = true
  }
}
