terraform {
  required_version = ">= 1.3.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# -------------- S3 Buckets --------------

resource "aws_s3_bucket" "raw" {
  bucket = var.raw_bucket_name

  tags = {
    Name        = "cdc-chronic-disease-raw"
    Environment = "assignment"
  }
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket = aws_s3_bucket.raw.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket" "processed" {
  bucket = var.processed_bucket_name

  tags = {
    Name        = "cdc-chronic-disease-processed"
    Environment = "assignment"
  }
}

resource "aws_s3_bucket_public_access_block" "processed" {
  bucket = aws_s3_bucket.processed.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket" "scripts" {
  bucket = var.scripts_bucket_name

  tags = {
    Name        = "cdc-chronic-disease-scripts"
    Environment = "assignment"
  }
}

resource "aws_s3_bucket_public_access_block" "scripts" {
  bucket = aws_s3_bucket.scripts.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# -------------- IAM Role for Glue --------------

data "aws_iam_policy_document" "glue_assume_role" {
  statement {
    effect = "Allow"

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }

    actions = ["sts:AssumeRole"]
  }
}

resource "aws_iam_role" "glue_role" {
  name               = "scenehealth-chronic-disease-glue-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume_role.json
}

# Attach AWS managed Glue role policy
resource "aws_iam_role_policy_attachment" "glue_service_policy" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# S3 access for our three buckets
data "aws_iam_policy_document" "glue_s3_policy_doc" {
  statement {
    effect = "Allow"

    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:ListBucket"
    ]

    resources = [
      aws_s3_bucket.raw.arn,
      "${aws_s3_bucket.raw.arn}/*",
      aws_s3_bucket.processed.arn,
      "${aws_s3_bucket.processed.arn}/*",
      aws_s3_bucket.scripts.arn,
      "${aws_s3_bucket.scripts.arn}/*",
    ]
  }
}

resource "aws_iam_policy" "glue_s3_policy" {
  name   = "scenehealth-chronic-disease-glue-s3"
  policy = data.aws_iam_policy_document.glue_s3_policy_doc.json
}

resource "aws_iam_role_policy_attachment" "glue_s3_policy_attach" {
  role       = aws_iam_role.glue_role.name
  policy_arn = aws_iam_policy.glue_s3_policy.arn
}

# -------------- Glue Job --------------

resource "aws_glue_job" "chronic_disease_etl" {
  name     = "cdc-chronic-disease-etl"
  role_arn = aws_iam_role.glue_role.arn

  glue_version = "4.0"
  number_of_workers = 2
  worker_type       = "G.1X"

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/scripts/chronic_disease_etl.py"
  }

  default_arguments = {
    "--job-language"                = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"              = "true"

    # You can pass parameters to your script here too if you want
    "--RAW_BUCKET"       = aws_s3_bucket.raw.bucket
    "--RAW_KEY"          = "input/cdc_chronic_disease.csv"
    "--PROCESSED_BUCKET" = aws_s3_bucket.processed.bucket
    "--PROCESSED_PREFIX" = "output/cleaned/"
  }

  max_retries = 1

  tags = {
    Environment = "assignment"
    Project     = "scenehealth-etl"
  }
}
