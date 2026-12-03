terraform {
  required_version = ">= 1.7, < 2.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.7"
    }
  }
}

variable "region" { type = string }
variable "account_id" {
  type = string
  validation {
    condition     = can(regex("^\\d{12}$", var.account_id))
    error_message = "Supply the authorized 12-digit AWS account."
  }
}
variable "prefix" {
  type    = string
  default = "p7-demo"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,18}[a-z0-9]$", var.prefix))
    error_message = "Use a short lowercase project name."
  }
}
variable "redshift" {
  description = "Optional private warehouse. Supply three subnets in separate AZs and the SG of the authorized dbt runner."
  type        = object({ subnet_ids = list(string), vpc_id = string, runner_security_group_id = string })
  default     = null
}
variable "allow_demo_bucket_teardown" {
  type    = bool
  default = false
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
  default_tags {
    tags = { Project = "P7", Environment = "temporary-demo" }
  }
}
data "aws_partition" "current" {}
locals {
  bucket     = "${var.prefix}-${var.account_id}-${var.region}"
  prefix_arn = "arn:${data.aws_partition.current.partition}:s3:::${local.bucket}"
  database   = replace(var.prefix, "-", "_")
  services = {
    ingest    = ["lambda.amazonaws.com"]
    glue      = ["glue.amazonaws.com"]
    warehouse = ["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"]
  }
  revision = sha256(join("", [filesha256("${path.module}/../../cloud/glue_job.py"),
  filesha256("${path.module}/../../contracts/events.py"), filesha256("${path.module}/../../cloud/manifests.py")]))
}

resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = var.allow_demo_bucket_teardown
}
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_policy" "lake" {
  bucket = aws_s3_bucket.lake.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Sid = "RequireTLS", Effect = "Deny", Principal = "*", Action = "s3:*",
    Resource = [local.prefix_arn, "${local.prefix_arn}/*"], Condition = { Bool = { "aws:SecureTransport" = "false" } } },
    { Sid      = "RequireImmutableDelivery", Effect = "Deny", Principal = "*", Action = "s3:PutObject",
      Resource = [for p in ["raw", "deliveries", "receipts", "exports"] : "${local.prefix_arn}/${p}/*"],
    Condition = { Null = { "s3:if-none-match" = "true" } } }
  ] })
}
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  dynamic "rule" {
    for_each = toset(["raw", "deliveries", "receipts", "prepared", "quarantine", "exports", "athena"])
    content {
      id     = "temporary-${rule.value}"
      status = "Enabled"
      filter { prefix = "${rule.value}/" }
      expiration { days = 30 }
      noncurrent_version_expiration { noncurrent_days = 7 }
    }
  }
  rule {
    id     = "incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
  }
  depends_on = [aws_s3_bucket_versioning.lake]
}

resource "aws_iam_role" "service" {
  for_each = local.services
  name     = "${var.prefix}-${each.key}"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Principal = { Service = each.value }, Action = "sts:AssumeRole" }
  ] })
}
locals {
  permissions = {
    ingest = [
      { actions = ["s3:GetObject"], paths = ["deliveries/*", "raw/*", "receipts/*"] },
      { actions = ["s3:PutObject"], paths = ["receipts/*"] }
    ]
    glue = [
      { actions = ["s3:GetObject"], paths = ["scripts/*", "receipts/*", "raw/*", "prepared/*", "exports/*"] },
      { actions = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:DeleteObject"], paths = ["prepared/*", "quarantine/*"] },
      { actions = ["s3:PutObject"], paths = ["exports/*"] }
    ]
    warehouse = [
      { actions = ["s3:GetObject"], paths = ["exports/*", "prepared/*"] }
    ]
  }
}
resource "aws_iam_role_policy" "storage" {
  for_each = local.permissions
  role     = aws_iam_role.service[each.key].id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat([
    for access in each.value : {
      Effect = "Allow", Action = access.actions, Resource = [for p in access.paths : "${local.prefix_arn}/${p}"]
      }], [for statement in [
      { Effect = "Allow", Action = ["s3:GetBucketLocation"], Resource = local.prefix_arn },
      { Effect = "Allow", Action = ["s3:ListBucket"], Resource = local.prefix_arn, Condition = {
        StringLike = { "s3:prefix" = distinct(flatten([for access in each.value : access.paths])) }
      } }
  ] : statement if each.key != "ingest"]) })
}
resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${var.prefix}-receipt"
  retention_in_days = 7
}
resource "aws_iam_role_policy" "lambda_logs" {
  role = aws_iam_role.service["ingest"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.lambda.arn}:*" }
  ] })
}
resource "aws_iam_role_policy" "glue_logs" {
  role = aws_iam_role.service["glue"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
    Resource = "arn:${data.aws_partition.current.partition}:logs:${var.region}:${var.account_id}:log-group:/aws-glue/*" },
    { Effect = "Allow", Action = "cloudwatch:PutMetricData", Resource = "*",
    Condition = { StringEquals = { "cloudwatch:namespace" = "Glue" } } }
  ] })
}
data "archive_file" "receipt" {
  type        = "zip"
  output_path = "${path.module}/.terraform/receipt.zip"
  dynamic "source" {
    for_each = toset(["lambda_handler.py", "manifests.py"])
    content {
      content  = file("${path.module}/../../cloud/${source.value}")
      filename = source.value
    }
  }
}
resource "aws_lambda_function" "receipt" {
  function_name                  = "${var.prefix}-receipt"
  role                           = aws_iam_role.service["ingest"].arn
  handler                        = "lambda_handler.handler"
  runtime                        = "python3.12"
  timeout                        = 30
  memory_size                    = 128
  reserved_concurrent_executions = 2
  filename                       = data.archive_file.receipt.output_path
  source_code_hash               = data.archive_file.receipt.output_base64sha256
  environment { variables = { P7_BUCKET = aws_s3_bucket.lake.id } }
  depends_on = [aws_iam_role_policy.lambda_logs]
}
resource "aws_lambda_permission" "s3" {
  action         = "lambda:InvokeFunction"
  function_name  = aws_lambda_function.receipt.function_name
  principal      = "s3.amazonaws.com"
  source_arn     = aws_s3_bucket.lake.arn
  source_account = var.account_id
}
resource "aws_s3_bucket_notification" "delivery" {
  bucket = aws_s3_bucket.lake.id
  lambda_function {
    lambda_function_arn = aws_lambda_function.receipt.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "deliveries/"
    filter_suffix       = ".json"
  }
  depends_on = [aws_lambda_permission.s3]
}
resource "aws_cloudwatch_metric_alarm" "receipt_errors" {
  alarm_name          = "${var.prefix}-receipt-errors"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.receipt.function_name }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
}

data "archive_file" "libraries" {
  type        = "zip"
  output_path = "${path.module}/.terraform/p7_glue.zip"
  dynamic "source" {
    for_each = toset(["contracts/__init__.py", "contracts/events.py", "cloud/__init__.py", "cloud/manifests.py"])
    content {
      filename = source.value
      content  = file("${path.module}/../../${source.value}")
    }
  }
}
resource "aws_s3_object" "lib" {
  bucket      = aws_s3_bucket.lake.id
  key         = "scripts/${local.revision}/libraries.zip"
  source      = data.archive_file.libraries.output_path
  source_hash = data.archive_file.libraries.output_base64sha256
}
resource "aws_s3_object" "scripts" {
  for_each    = toset(["glue_job.py", "emr_profile.py"])
  bucket      = aws_s3_bucket.lake.id
  key         = "scripts/${filesha256("${path.module}/../../cloud/${each.key}")}/${each.key}"
  source      = "${path.module}/../../cloud/${each.key}"
  source_hash = filesha256("${path.module}/../../cloud/${each.key}")
}
resource "aws_glue_job" "prepare" {
  name              = "${var.prefix}-prepare"
  role_arn          = aws_iam_role.service["glue"].arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 20
  max_retries       = 0
  execution_property { max_concurrent_runs = 1 }
  command {
    name            = "glueetl"
    script_location = "s3://${local.bucket}/${aws_s3_object.scripts["glue_job.py"].key}"
    python_version  = "3"
  }
  default_arguments = {
    "--extra-py-files" = "s3://${local.bucket}/${aws_s3_object.lib.key}"
    "--enable-metrics" = "true"
    "--revision"       = local.revision
    "--bucket"         = local.bucket
  }
}
resource "aws_glue_catalog_database" "engineering" { name = local.database }
resource "aws_athena_workgroup" "demo" {
  name = var.prefix
  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 104857600
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.id}/athena/"
      encryption_configuration { encryption_option = "SSE_S3" }
    }
  }
  force_destroy = var.allow_demo_bucket_teardown
}
output "delivery_bucket" { value = aws_s3_bucket.lake.id }
output "glue_job" { value = aws_glue_job.prepare.name }
output "transform_revision" { value = local.revision }
output "athena_workgroup" { value = aws_athena_workgroup.demo.name }
output "catalog_database" { value = aws_glue_catalog_database.engineering.name }
output "copy_role" { value = aws_iam_role.service["warehouse"].arn }
output "emr_script" { value = "s3://${local.bucket}/${aws_s3_object.scripts["emr_profile.py"].key}" }
