# =============================================================================
# Root Module Variables
# =============================================================================
#
# All variables have sensible defaults for a development environment.
# Override via terraform.tfvars or CI/CD pipeline variables for staging/production.
#
# =============================================================================

variable "region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment (dev, staging, production)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "production"], var.environment)
    error_message = "Environment must be one of: dev, staging, production."
  }
}

variable "project_name" {
  description = "Project identifier used in resource naming and tagging"
  type        = string
  default     = "docprocessing"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,20}$", var.project_name))
    error_message = "Project name must be lowercase alphanumeric with hyphens, 3-21 chars."
  }
}

variable "vpc_cidr" {
  description = "CIDR block for the VPC — must be large enough for 6 subnets"
  type        = string
  default     = "10.0.0.0/16"
}

variable "eks_node_instance_type" {
  description = "EC2 instance type for EKS managed node group"
  type        = string
  default     = "t3.large"
}

variable "eks_node_count" {
  description = "Desired number of EKS worker nodes"
  type        = number
  default     = 3

  validation {
    condition     = var.eks_node_count >= 2 && var.eks_node_count <= 20
    error_message = "Node count must be between 2 and 20."
  }
}

variable "rds_instance_class" {
  description = "RDS instance class for PostgreSQL"
  type        = string
  default     = "db.t3.medium"
}

variable "kafka_broker_count" {
  description = "Number of MSK broker nodes (should match or exceed AZ count)"
  type        = number
  default     = 3

  validation {
    condition     = var.kafka_broker_count >= 3
    error_message = "Kafka broker count must be at least 3 for production reliability."
  }
}

variable "kafka_instance_type" {
  description = "MSK broker instance type"
  type        = string
  default     = "kafka.t3.small"
}
