# Optional AWS audit bucket: configuration only, not a deployed service.
terraform {
  required_version = ">= 1.7.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "bucket_name" {
  description = "Globally unique audit artifact bucket name"
  type        = string
}

resource "aws_s3_bucket" "sentinel_audit" {
  bucket = var.bucket_name
  tags = {
    Project = "Sentinel"
    Purpose = "audit-demo"
  }
}

resource "aws_s3_bucket_public_access_block" "sentinel_audit" {
  bucket                  = aws_s3_bucket.sentinel_audit.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "sentinel_audit" {
  bucket = aws_s3_bucket.sentinel_audit.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "sentinel_audit" {
  bucket = aws_s3_bucket.sentinel_audit.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "sentinel_audit" {
  bucket = aws_s3_bucket.sentinel_audit.id

  rule {
    id     = "expire-old-audit-revisions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }
}

output "audit_bucket" {
  value = aws_s3_bucket.sentinel_audit.bucket
}
