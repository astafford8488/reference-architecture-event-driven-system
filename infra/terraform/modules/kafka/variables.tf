# =============================================================================
# Kafka (MSK) Module Variables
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
  description = "ID of the VPC to deploy MSK into"
  type        = string
}

variable "private_subnet_ids" {
  description = "List of private subnet IDs for MSK broker placement"
  type        = list(string)
}

variable "broker_count" {
  description = "Number of Kafka broker nodes"
  type        = number
  default     = 3
}

variable "instance_type" {
  description = "MSK broker instance type"
  type        = string
  default     = "kafka.t3.small"
}

variable "allowed_security_group_ids" {
  description = "Security group IDs allowed to connect to the MSK brokers"
  type        = list(string)
  default     = []
}
