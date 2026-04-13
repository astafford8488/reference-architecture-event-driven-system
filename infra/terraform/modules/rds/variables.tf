# =============================================================================
# RDS Module Variables
# =============================================================================

variable "project_name" {
  description = "Project name used for resource naming"
  type        = string
}

variable "environment" {
  description = "Deployment environment identifier"
  type        = string
}

variable "vpc_id" {
  description = "ID of the VPC to deploy RDS into"
  type        = string
}

variable "private_subnet_ids" {
  description = "List of private subnet IDs for RDS subnet group"
  type        = list(string)
}

variable "instance_class" {
  description = "RDS instance class"
  type        = string
  default     = "db.t3.medium"
}

variable "allowed_security_group_ids" {
  description = "Security group IDs allowed to connect to the RDS instance"
  type        = list(string)
  default     = []
}
