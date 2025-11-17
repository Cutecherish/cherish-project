# Scene Health – ETL Assignment (CDC Chronic Disease Data)

## Overview

This project implements a simple ETL pipeline on AWS using Terraform and AWS Glue.

The pipeline ingests publicly available **CDC Chronic Disease Indicators** data,
performs basic cleaning and transformation, and writes the processed dataset back
to S3 in an analytics-friendly format.

This is conceptually similar to how Scene Health might prepare population-level
chronic disease data to support medication adherence, clinical decision support,
or reporting use cases.

## Architecture

**Services used**

- **Amazon S3**
  - `raw` bucket for the original CSV from the CDC
  - `processed` bucket for the cleaned / transformed output
  - `scripts` bucket to store the Glue ETL (python) script
- **AWS Glue**
  - One Glue Job that reads from the raw bucket, transforms the data, and
    writes the result to the processed bucket
- **Terraform**
  - Provisions all buckets, IAM roles/policies, and the Glue Job

High-level flow:

1. Download CDC Chronic Disease CSV.
2. Upload CSV to the **raw S3 bucket**.
3. Run the Glue ETL job.
4. Read the cleaned data from the **processed S3 bucket**.
5. Use ParquetViewer tool to view the outcome of the cleaned data from the **processed S3 bucket**.
    https://github.com/mukunku/ParquetViewer

## Dataset

**Source:** CDC Chronic Disease Indicators  
**URL:**

https://chronicdata.cdc.gov/api/views/cjae-szjv/rows.csv?accessType=DOWNLOAD

The dataset contains chronic disease indicators by year and location, including
topics such as diabetes, asthma, mental health, and substance use.

## Prerequisites

- AWS account with permissions to create S3, IAM roles/policies, and Glue jobs
- Terraform >= 1.3
- AWS CLI configured (e.g. `aws configure`)

## Deploying the Infrastructure

1. Clone or download this repository.

2. Update bucket names in `main.tf` if needed so they are globally unique:
in my case I used the naming convention below

   ```hcl
   variable "raw_bucket_name"      { default = "chronic-disease-raw-cheridona" }
   variable "processed_bucket_name"{ default = "chronic-disease-processed-cheridona" }
   variable "scripts_bucket_name"  { default = "chronic-disease-scripts-cheridona" }


The chronic_disease_etl.py script does:
    Reads the raw CDC CSV from S3 (Extract)
    Keeps meaningful columns, drops empty ones, casts types (Transform)
    Writes it to S3 in a clean, analytics-ready format (Load)
    Logs counts and errors so you can show you care about observability

### Use the below to Initialize and apply Terraform:
    terraform init
    terraform plan
    terraform apply


#### Uploading the Dataset and Script #####
1. Upload the Glue script
      File: chronic_disease_etl.py
      Destination: s3://<scripts-bucket-name>/scripts/chronic_disease_etl.py

2. Download the CDC dataset
      Download the CSV from:
      https://chronicdata.cdc.gov/api/views/cjae-szjv/rows.csv?accessType=DOWNLOAD

3. Upload the raw CSV
     Destination: s3://<raw-bucket-name>/input/cdc_chronic_disease.csv

The key input/cdc_chronic_disease.csv matches the default arguments in the
Glue job.

### Running the Glue Job
You can run the job from the AWS Console:
    1. Go to AWS Glue > Jobs.
    2. Select cdc-chronic-disease-etl.
    3. Click Run job.

The job will:
    Read the CSV from the raw bucket.
    Select a subset of relevant columns.
    Drop rows with missing key values.
    Cast numeric fields (YearStart, YearEnd, DataValue) to the correct types.
    Write the transformed data to:
s3://<processed-bucket-name>/output/cleaned/ in Parquet format.


You can verify the output by:
    Browsing the processed bucket in the S3 console.
    Downloading a file and opening it with a local tool (e.g. pandas or any
    Parquet viewer).