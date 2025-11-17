# -------------- Variables --------------

variable "aws_region" {
  description = "AWS region to deploy resources into"
  type        = string
  default     = "us-east-1"
}

variable "raw_bucket_name" {
  description = "S3 bucket for raw CDC chronic disease data"
  type        = string
  default     = "chronic-disease-raw-cheridona"
}

variable "processed_bucket_name" {
  description = "S3 bucket for processed/cleaned data"
  type        = string
  default     = "chronic-disease-processed-cheridona"
}

variable "scripts_bucket_name" {
  description = "S3 bucket to store Glue ETL scripts"
  type        = string
  default     = "chronic-disease-scripts-cheridona"
}
