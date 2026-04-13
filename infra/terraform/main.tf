# =============================================================================
# Intelligent Document Processing Pipeline — Root Terraform Configuration
# =============================================================================
#
# Architecture Overview:
#   This root module orchestrates an event-driven document processing system on AWS.
#   Documents flow through a Kafka-backed pipeline: ingestion -> classification ->
#   extraction -> validation -> storage, with each stage handled by independent
#   consumer workers for horizontal scalability and fault isolation.
#
# Design Decisions:
#   - MSK (Managed Streaming for Kafka) over self-managed Kafka for operational
#     simplicity and built-in HA across 3 AZs
#   - EKS for container orchestration with IRSA for least-privilege IAM
#   - RDS PostgreSQL with logical replication for CDC/event sourcing patterns
#   - S3 for durable document storage with versioning and encryption at rest
#
# =============================================================================

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # Remote state configuration — uncomment and configure for team use
  # backend "s3" {
  #   bucket         = "docprocessing-terraform-state"
  #   key            = "infrastructure/terraform.tfstate"
  #   region         = "us-east-1"
  #   dynamodb_table = "terraform-locks"
  #   encrypt        = true
  # }
}

# -----------------------------------------------------------------------------
# Provider Configuration
# -----------------------------------------------------------------------------

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "Terraform"
      Repository  = "reference-architecture-event-driven-system"
    }
  }
}

# -----------------------------------------------------------------------------
# Data Sources
# -----------------------------------------------------------------------------

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

# -----------------------------------------------------------------------------
# Networking — VPC with public/private subnet topology
# -----------------------------------------------------------------------------

module "vpc" {
  source = "./modules/vpc"

  project_name = var.project_name
  environment  = var.environment
  vpc_cidr     = var.vpc_cidr
}

# -----------------------------------------------------------------------------
# Compute — EKS Cluster for running API + Worker containers
# -----------------------------------------------------------------------------

module "eks" {
  source = "./modules/eks"

  project_name       = var.project_name
  environment        = var.environment
  vpc_id             = module.vpc.vpc_id
  private_subnet_ids = module.vpc.private_subnet_ids
  node_instance_type = var.eks_node_instance_type
  node_count         = var.eks_node_count
}

# -----------------------------------------------------------------------------
# Messaging — Amazon MSK (Managed Kafka) for event streaming
# -----------------------------------------------------------------------------

module "kafka" {
  source = "./modules/kafka"

  project_name       = var.project_name
  environment        = var.environment
  vpc_id             = module.vpc.vpc_id
  private_subnet_ids = module.vpc.private_subnet_ids
  broker_count       = var.kafka_broker_count
  instance_type      = var.kafka_instance_type

  # Allow traffic from EKS worker nodes
  allowed_security_group_ids = [module.eks.node_security_group_id]
}

# -----------------------------------------------------------------------------
# Database — RDS PostgreSQL for document metadata and processing state
# -----------------------------------------------------------------------------

module "rds" {
  source = "./modules/rds"

  project_name       = var.project_name
  environment        = var.environment
  vpc_id             = module.vpc.vpc_id
  private_subnet_ids = module.vpc.private_subnet_ids
  instance_class     = var.rds_instance_class

  # Allow traffic from EKS worker nodes
  allowed_security_group_ids = [module.eks.node_security_group_id]
}

# -----------------------------------------------------------------------------
# Storage — S3 bucket for raw and processed document storage
# -----------------------------------------------------------------------------

resource "aws_s3_bucket" "documents" {
  bucket = "${var.project_name}-${var.environment}-documents-${data.aws_caller_identity.current.account_id}"

  tags = {
    Name = "${var.project_name}-${var.environment}-documents"
  }
}

# Enable versioning for audit trail and accidental deletion protection
resource "aws_s3_bucket_versioning" "documents" {
  bucket = aws_s3_bucket.documents.id

  versioning_configuration {
    status = "Enabled"
  }
}

# Server-side encryption using AWS-managed keys
resource "aws_s3_bucket_server_side_encryption_configuration" "documents" {
  bucket = aws_s3_bucket.documents.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms"
    }
    bucket_key_enabled = true
  }
}

# Block all public access — documents are accessed via presigned URLs or IRSA
resource "aws_s3_bucket_public_access_block" "documents" {
  bucket = aws_s3_bucket.documents.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Lifecycle rules: move processed documents to cheaper storage tiers
resource "aws_s3_bucket_lifecycle_configuration" "documents" {
  bucket = aws_s3_bucket.documents.id

  rule {
    id     = "archive-processed-documents"
    status = "Enabled"

    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 365
      storage_class = "GLACIER"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }
}
