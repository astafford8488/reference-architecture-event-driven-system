# =============================================================================
# RDS Module — PostgreSQL 15 with Logical Replication
# =============================================================================
#
# Design Decisions:
#   - PostgreSQL 15 for JSONB performance, improved sorting, and MERGE support
#   - Logical replication enabled (wal_level=logical) to support:
#     * CDC (Change Data Capture) for event sourcing
#     * Zero-downtime migrations via logical replication slots
#     * Read replicas for reporting without impacting transactional workloads
#   - Multi-AZ deployment for production reliability (configurable)
#   - Automated backups with 7-day retention for point-in-time recovery
#   - Deletion protection enabled — must be explicitly disabled before destroy
#   - Performance Insights enabled for query-level performance analysis
#   - Enhanced monitoring for OS-level metrics (CPU steal, disk queue depth)
#
# =============================================================================

locals {
  identifier = "${var.project_name}-${var.environment}-postgres"
}

# -----------------------------------------------------------------------------
# Subnet Group — places RDS across multiple AZs in private subnets
# -----------------------------------------------------------------------------

resource "aws_db_subnet_group" "main" {
  name        = "${local.identifier}-subnet-group"
  description = "Subnet group for ${local.identifier} across private subnets"
  subnet_ids  = var.private_subnet_ids

  tags = {
    Name = "${local.identifier}-subnet-group"
  }
}

# -----------------------------------------------------------------------------
# Security Group — controls access to the RDS instance
# -----------------------------------------------------------------------------

resource "aws_security_group" "rds" {
  name_prefix = "${local.identifier}-"
  description = "Security group for PostgreSQL RDS instance"
  vpc_id      = var.vpc_id

  tags = {
    Name = "${local.identifier}-sg"
  }

  lifecycle {
    create_before_destroy = true
  }
}

# Allow PostgreSQL connections from EKS worker nodes
resource "aws_security_group_rule" "rds_from_eks" {
  count = length(var.allowed_security_group_ids)

  type                     = "ingress"
  from_port                = 5432
  to_port                  = 5432
  protocol                 = "tcp"
  source_security_group_id = var.allowed_security_group_ids[count.index]
  security_group_id        = aws_security_group.rds.id
  description              = "Allow PostgreSQL connections from EKS nodes"
}

resource "aws_security_group_rule" "rds_egress" {
  type              = "egress"
  from_port         = 0
  to_port           = 0
  protocol          = "-1"
  cidr_blocks       = ["0.0.0.0/0"]
  security_group_id = aws_security_group.rds.id
  description       = "Allow all outbound traffic"
}

# -----------------------------------------------------------------------------
# Parameter Group — PostgreSQL tuning with logical replication
# -----------------------------------------------------------------------------

resource "aws_db_parameter_group" "main" {
  name        = "${local.identifier}-params"
  family      = "postgres15"
  description = "Custom parameter group for document processing pipeline"

  # Enable logical replication for CDC and event sourcing patterns
  parameter {
    name  = "rds.logical_replication"
    value = "1"
  }

  # WAL settings for logical replication
  parameter {
    name  = "max_replication_slots"
    value = "10"
  }

  parameter {
    name  = "max_wal_senders"
    value = "10"
  }

  # Connection and memory tuning
  parameter {
    name  = "max_connections"
    value = "200"
  }

  parameter {
    name  = "shared_buffers"
    value = "{DBInstanceClassMemory/4}"
  }

  parameter {
    name  = "effective_cache_size"
    value = "{DBInstanceClassMemory*3/4}"
  }

  # Logging — capture slow queries for performance analysis
  parameter {
    name  = "log_min_duration_statement"
    value = "1000"  # Log queries taking longer than 1 second
  }

  parameter {
    name  = "log_statement"
    value = "ddl"  # Log all DDL statements
  }

  # JSONB and sorting optimizations for document metadata queries
  parameter {
    name  = "work_mem"
    value = "65536"  # 64MB — generous for complex JSONB queries
  }

  tags = {
    Name = "${local.identifier}-params"
  }
}

# -----------------------------------------------------------------------------
# IAM Role for Enhanced Monitoring
# -----------------------------------------------------------------------------

resource "aws_iam_role" "rds_monitoring" {
  name = "${local.identifier}-monitoring-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "monitoring.rds.amazonaws.com"
        }
      }
    ]
  })

  tags = {
    Name = "${local.identifier}-monitoring-role"
  }
}

resource "aws_iam_role_policy_attachment" "rds_monitoring" {
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonRDSEnhancedMonitoringRole"
  role       = aws_iam_role.rds_monitoring.name
}

# -----------------------------------------------------------------------------
# RDS PostgreSQL Instance
# -----------------------------------------------------------------------------

resource "aws_db_instance" "main" {
  identifier = local.identifier

  # Engine configuration
  engine               = "postgres"
  engine_version       = "15.4"
  instance_class       = var.instance_class
  parameter_group_name = aws_db_parameter_group.main.name

  # Storage
  allocated_storage     = 50
  max_allocated_storage = 200  # Enable storage autoscaling up to 200GB
  storage_type          = "gp3"
  storage_encrypted     = true

  # Database configuration
  db_name  = "docprocessing"
  username = "docadmin"
  port     = 5432

  # Manage the password via AWS Secrets Manager for rotation support
  manage_master_user_password = true

  # Networking
  db_subnet_group_name   = aws_db_subnet_group.main.name
  vpc_security_group_ids = [aws_security_group.rds.id]
  publicly_accessible    = false
  multi_az               = var.environment == "production" ? true : false

  # Backup and recovery
  backup_retention_period   = 7
  backup_window             = "03:00-04:00"  # UTC — during low-traffic hours
  maintenance_window        = "sun:04:00-sun:05:00"
  copy_tags_to_snapshot     = true
  delete_automated_backups  = false
  final_snapshot_identifier = "${local.identifier}-final-snapshot"
  deletion_protection       = true
  skip_final_snapshot       = false

  # Monitoring
  performance_insights_enabled    = true
  performance_insights_retention_period = 7  # Days — use 731 for production
  monitoring_interval             = 60  # Enhanced monitoring every 60 seconds
  monitoring_role_arn             = aws_iam_role.rds_monitoring.arn

  # Upgrades
  auto_minor_version_upgrade  = true
  allow_major_version_upgrade = false

  tags = {
    Name = local.identifier
  }
}
