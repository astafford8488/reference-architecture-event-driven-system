# =============================================================================
# MSK Module — Amazon Managed Streaming for Apache Kafka
# =============================================================================
#
# Design Decisions:
#   - 3 brokers across 3 AZs for fault tolerance (survives 1 AZ failure)
#   - auto.create.topics.enable=true simplifies development; disable in prod
#     and manage topics declaratively via Terraform or a topic management tool
#   - default.replication.factor=3 ensures every topic partition has 3 replicas
#   - min.insync.replicas=2 prevents data loss on broker failure
#   - num.partitions=3 matches broker count for even load distribution
#   - TLS encryption in-transit between brokers and between clients/brokers
#   - CloudWatch logging for broker-level metrics and troubleshooting
#   - Enhanced monitoring enabled for consumer lag visibility
#
# Topics in this pipeline:
#   documents.uploaded    -> classifier reads
#   documents.classified  -> extractor reads
#   documents.extracted   -> validator reads
#   documents.validated   -> storage worker reads
#   documents.completed   -> notifier reads
#   documents.dlq         -> dead letter queue for failed messages
#
# =============================================================================

locals {
  cluster_name = "${var.project_name}-${var.environment}-msk"
}

# -----------------------------------------------------------------------------
# MSK Configuration — broker-level Kafka settings
# -----------------------------------------------------------------------------

resource "aws_msk_configuration" "main" {
  name              = "${local.cluster_name}-config"
  kafka_versions    = ["3.5.1"]
  description       = "Kafka configuration for document processing pipeline"

  server_properties = <<-PROPERTIES
    # Topic defaults — tuned for the document processing pipeline
    auto.create.topics.enable=true
    default.replication.factor=3
    min.insync.replicas=2
    num.partitions=3

    # Consumer group settings
    group.initial.rebalance.delay.ms=3000
    offsets.topic.replication.factor=3

    # Log retention — keep 7 days of messages for reprocessing
    log.retention.hours=168
    log.retention.bytes=-1

    # Message size — allow up to 10MB for large document payloads
    message.max.bytes=10485760
    replica.fetch.max.bytes=10485760

    # Transaction support for exactly-once semantics
    transaction.state.log.replication.factor=3
    transaction.state.log.min.isr=2

    # Compression — reduce network and storage costs
    compression.type=lz4
  PROPERTIES
}

# -----------------------------------------------------------------------------
# Security Group — controls access to MSK brokers
# -----------------------------------------------------------------------------

resource "aws_security_group" "msk" {
  name_prefix = "${local.cluster_name}-"
  description = "Security group for MSK Kafka brokers"
  vpc_id      = var.vpc_id

  tags = {
    Name = "${local.cluster_name}-sg"
  }

  lifecycle {
    create_before_destroy = true
  }
}

# Allow Kafka client connections from EKS worker nodes
resource "aws_security_group_rule" "msk_from_eks" {
  count = length(var.allowed_security_group_ids)

  type                     = "ingress"
  from_port                = 9092
  to_port                  = 9098
  protocol                 = "tcp"
  source_security_group_id = var.allowed_security_group_ids[count.index]
  security_group_id        = aws_security_group.msk.id
  description              = "Allow Kafka client connections from EKS nodes"
}

# Allow inter-broker communication
resource "aws_security_group_rule" "msk_self" {
  type              = "ingress"
  from_port         = 0
  to_port           = 65535
  protocol          = "tcp"
  self              = true
  security_group_id = aws_security_group.msk.id
  description       = "Allow inter-broker replication traffic"
}

# Allow Zookeeper communication (managed internally by MSK)
resource "aws_security_group_rule" "msk_zookeeper" {
  type              = "ingress"
  from_port         = 2181
  to_port           = 2181
  protocol          = "tcp"
  self              = true
  security_group_id = aws_security_group.msk.id
  description       = "Allow Zookeeper client connections"
}

resource "aws_security_group_rule" "msk_egress" {
  type              = "egress"
  from_port         = 0
  to_port           = 0
  protocol          = "-1"
  cidr_blocks       = ["0.0.0.0/0"]
  security_group_id = aws_security_group.msk.id
  description       = "Allow all outbound traffic"
}

# -----------------------------------------------------------------------------
# CloudWatch Log Group for MSK Broker Logs
# -----------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "msk" {
  name              = "/aws/msk/${local.cluster_name}"
  retention_in_days = 14

  tags = {
    Name = "${local.cluster_name}-logs"
  }
}

# -----------------------------------------------------------------------------
# MSK Cluster
# -----------------------------------------------------------------------------

resource "aws_msk_cluster" "main" {
  cluster_name           = local.cluster_name
  kafka_version          = "3.5.1"
  number_of_broker_nodes = var.broker_count

  configuration_info {
    arn      = aws_msk_configuration.main.arn
    revision = aws_msk_configuration.main.latest_revision
  }

  broker_node_group_info {
    instance_type   = var.instance_type
    client_subnets  = var.private_subnet_ids
    security_groups = [aws_security_group.msk.id]

    storage_info {
      ebs_storage_info {
        volume_size = 100  # GB per broker — adjust based on retention and throughput
      }
    }
  }

  # Encryption settings
  encryption_info {
    encryption_in_transit {
      client_broker = "TLS_PLAINTEXT"  # Use "TLS" in production
      in_cluster    = true
    }
  }

  # Enhanced monitoring for consumer lag and partition-level metrics
  enhanced_monitoring = "PER_TOPIC_PER_PARTITION"

  # Broker logging to CloudWatch
  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
    }
  }

  # Open monitoring with Prometheus (for Grafana dashboards)
  open_monitoring {
    prometheus {
      jmx_exporter {
        enabled_in_broker = true
      }
      node_exporter {
        enabled_in_broker = true
      }
    }
  }

  tags = {
    Name = local.cluster_name
  }
}
