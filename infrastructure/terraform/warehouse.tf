resource "aws_security_group" "warehouse" {
  count       = var.redshift == null ? 0 : 1
  name_prefix = "${var.prefix}-rs-"
  description = "Private SQL endpoint for the P7 runner"
  vpc_id      = var.redshift.vpc_id
  ingress {
    from_port       = 5439
    to_port         = 5439
    protocol        = "tcp"
    security_groups = [var.redshift.runner_security_group_id]
  }
  egress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_redshiftserverless_namespace" "warehouse" {
  count                 = var.redshift == null ? 0 : 1
  namespace_name        = var.prefix
  db_name               = "p7"
  admin_username        = "p7owner"
  manage_admin_password = true
  iam_roles             = [aws_iam_role.service["warehouse"].arn]
  default_iam_role_arn  = aws_iam_role.service["warehouse"].arn
}
resource "aws_redshiftserverless_workgroup" "warehouse" {
  count               = var.redshift == null ? 0 : 1
  namespace_name      = aws_redshiftserverless_namespace.warehouse[0].namespace_name
  workgroup_name      = var.prefix
  base_capacity       = 8
  max_capacity        = 8
  publicly_accessible = false
  subnet_ids          = var.redshift.subnet_ids
  security_group_ids  = [aws_security_group.warehouse[0].id]
  config_parameter {
    parameter_key   = "require_ssl"
    parameter_value = "true"
  }
}
resource "aws_redshiftserverless_usage_limit" "warehouse" {
  count         = var.redshift == null ? 0 : 1
  resource_arn  = aws_redshiftserverless_workgroup.warehouse[0].arn
  usage_type    = "serverless-compute"
  amount        = 8
  period        = "daily"
  breach_action = "deactivate"
}
output "redshift_endpoint" {
  value = try(aws_redshiftserverless_workgroup.warehouse[0].endpoint[0].address, null)
}
