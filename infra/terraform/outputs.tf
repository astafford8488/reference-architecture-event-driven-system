# =============================================================================
# Root Module Outputs
# =============================================================================
#
# These outputs are consumed by CI/CD pipelines, Kubernetes manifests (via
# template substitution), and other Terraform configurations.
#
# =============================================================================

output "vpc_id" {
  description = "ID of the VPC hosting all infrastructure"
  value       = module.vpc.vpc_id
}

output "eks_cluster_endpoint" {
  description = "Endpoint URL for the EKS Kubernetes API server"
  value       = module.eks.cluster_endpoint
  sensitive   = false
}

output "eks_cluster_name" {
  description = "Name of the EKS cluster (used by kubectl and CI/CD)"
  value       = module.eks.cluster_name
}

output "kafka_bootstrap_brokers" {
  description = "Comma-separated list of MSK broker endpoints for Kafka clients"
  value       = module.kafka.bootstrap_brokers
}

output "kafka_bootstrap_brokers_tls" {
  description = "TLS-enabled MSK broker endpoints"
  value       = module.kafka.bootstrap_brokers_tls
}

output "rds_endpoint" {
  description = "PostgreSQL RDS connection endpoint (host:port)"
  value       = module.rds.endpoint
}

output "rds_database_name" {
  description = "Name of the default PostgreSQL database"
  value       = module.rds.database_name
}

output "s3_bucket_name" {
  description = "Name of the S3 bucket for document storage"
  value       = aws_s3_bucket.documents.id
}

output "s3_bucket_arn" {
  description = "ARN of the document storage bucket (for IAM policies)"
  value       = aws_s3_bucket.documents.arn
}
