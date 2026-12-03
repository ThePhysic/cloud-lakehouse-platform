mock_provider "aws" {
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
}
variables {
  account_id = "123456789012"
  region     = "us-east-1"
}

run "read_only_default_footprint" {
  command = plan
  assert {
    condition     = length(aws_redshiftserverless_workgroup.warehouse) == 0 && aws_s3_bucket_public_access_block.lake.block_public_policy
    error_message = "Default storage must be private and the warehouse opt-in."
  }
  assert {
    condition     = aws_glue_job.prepare.timeout == 20 && aws_glue_job.prepare.number_of_workers == 2
    error_message = "Unexpected Glue resource bounds."
  }
  assert {
    condition = toset(flatten([
      for rule in aws_s3_bucket_lifecycle_configuration.lake.rule : [
        for match in rule.filter : match.prefix if length(rule.expiration) > 0
      ]
    ])) == toset(["raw/", "deliveries/", "receipts/", "prepared/", "quarantine/", "exports/", "athena/"])
    error_message = "Only data prefixes may expire. Provisioned deployment scripts must remain readable."
  }
}

run "private_warehouse" {
  command = plan
  variables {
    redshift = {
      subnet_ids               = ["subnet-aaaaaaaa", "subnet-bbbbbbbb", "subnet-cccccccc"]
      vpc_id                   = "vpc-aaaaaaaa"
      runner_security_group_id = "sg-aaaaaaaa"
    }
  }
  assert {
    condition     = !aws_redshiftserverless_workgroup.warehouse[0].publicly_accessible && aws_redshiftserverless_workgroup.warehouse[0].base_capacity == 8
    error_message = "The temporary warehouse requires private access and bounded capacity."
  }
  assert {
    condition     = toset(jsondecode(aws_iam_role.service["warehouse"].assume_role_policy).Statement[0].Principal.Service) == toset(["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"])
    error_message = "The COPY role must trust the Redshift and Redshift Serverless principals."
  }
}
