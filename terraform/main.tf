# rodrigo9541 · 2026-12-05
# Diario de bordo: sexta de novo, mas dessa vez mexendo em infra (corajoso, eu).
# Tudo aqui e Terraform pra ninguem sair clicando no console da AWS as escondidas.
# Bucket trancado a sete chaves + permissao minima pro Unity Catalog. Dorme tranquilo.
terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.50"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      project     = "aws-databricks-lakehouse"
      environment = var.environment
      managed_by  = "terraform"
    }
  }
}

# Workspace-level provider; auth via DATABRICKS_HOST / DATABRICKS_TOKEN.
provider "databricks" {}

locals {
  prefix = "${var.project}-${var.environment}"
}

data "aws_caller_identity" "current" {}

# ------------------------------------------------------------------ storage
# The actual data lake bucket. Account id in the name so it's globally unique
# and I don't get that annoying "bucket already exists" error at 11pm.
resource "aws_s3_bucket" "lake" {
  bucket = "${local.prefix}-lake-${data.aws_caller_identity.current.account_id}"
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "expire-landing-files"
    status = "Enabled"

    filter {
      prefix = "landing/"
    }

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }

    expiration {
      days = 180
    }
  }
}

# ------------------------------------------------------- unity catalog access
data "aws_iam_policy_document" "uc_trust" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"]
    }

    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [var.databricks_account_id]
    }
  }
}

resource "aws_iam_role" "uc_storage" {
  name               = "${local.prefix}-uc-storage"
  assume_role_policy = data.aws_iam_policy_document.uc_trust.json
}

data "aws_iam_policy_document" "uc_storage" {
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }

  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }
}

resource "aws_iam_role_policy" "uc_storage" {
  name   = "lake-read-write"
  role   = aws_iam_role.uc_storage.id
  policy = data.aws_iam_policy_document.uc_storage.json
}

resource "databricks_storage_credential" "lake" {
  name = "${local.prefix}-lake"

  aws_iam_role {
    role_arn = aws_iam_role.uc_storage.arn
  }
}

resource "databricks_external_location" "lake" {
  name            = "${local.prefix}-lake"
  url             = "s3://${aws_s3_bucket.lake.id}/"
  credential_name = databricks_storage_credential.lake.name
}

resource "databricks_catalog" "lakehouse" {
  name         = "lakehouse_${var.environment}"
  storage_root = "s3://${aws_s3_bucket.lake.id}/catalog"
  comment      = "Orders lakehouse (${var.environment})"

  depends_on = [databricks_external_location.lake]
}

resource "databricks_schema" "sales" {
  catalog_name = databricks_catalog.lakehouse.name
  name         = "sales"
}

resource "databricks_grants" "sales" {
  schema = "${databricks_catalog.lakehouse.name}.${databricks_schema.sales.name}"

  grant {
    principal  = var.analysts_group
    privileges = ["USE_SCHEMA", "SELECT"]
  }
}
