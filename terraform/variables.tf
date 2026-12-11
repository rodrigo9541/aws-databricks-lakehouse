# rodrigo9541 · 2026-12-05
# Diario de bordo: as variaveis que eu SEMPRE esqueco de setar e depois fico
# bravo com o terraform. Agora com default e validacao pra eu nao digitar "prd".
variable "project" {
  type    = string
  default = "orders-lakehouse"
}

variable "environment" {
  type    = string
  default = "dev"

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be dev or prod."
  }
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "databricks_account_id" {
  description = "Databricks account ID, used as the external ID in the Unity Catalog trust policy."
  type        = string
}

variable "analysts_group" {
  description = "Account-level group that gets read access to the sales schema."
  type        = string
  default     = "data-analysts"
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.id
}

output "catalog" {
  value = databricks_catalog.lakehouse.name
}
