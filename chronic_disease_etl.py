import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import col

# ----------------- Arguments -----------------

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "RAW_BUCKET", "RAW_KEY", "PROCESSED_BUCKET", "PROCESSED_PREFIX"],
)

RAW_BUCKET = args["RAW_BUCKET"]
RAW_KEY = args["RAW_KEY"]
PROCESSED_BUCKET = args["PROCESSED_BUCKET"]
PROCESSED_PREFIX = args["PROCESSED_PREFIX"]

input_path = f"s3://{RAW_BUCKET}/{RAW_KEY}"
output_path = f"s3://{PROCESSED_BUCKET}/{PROCESSED_PREFIX}"

# ----------------- Glue / Spark Setup -----------------

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
logger = glue_context.get_logger()

job = Job(glue_context)
job.init(args["JOB_NAME"], args)

logger.info(f"Starting ETL job. Input: {input_path}, Output: {output_path}")

try:
    # 1. Extract: read raw CSV from S3 as a Spark DataFrame
    source_df = spark.read.csv(input_path, header=True, inferSchema=True)

    # Data presence validation
    if source_df.count() == 0:
        logger.error("Source data is empty or inaccessible")
        job.commit()
        sys.exit(1)

    # Schema validation on DataFrame (per recommendation)
    if not source_df.schema.fields:  # No columns at all
        raise Exception("Source data contains no columns - please verify input data format and content")

    # Also guard on columns list for clarity
    if len(source_df.columns) == 0:
        raise ValueError("Source data has no columns")

    # Log the schema for debugging
    logger.info(f"Source data schema: {source_df.schema}")

    # Log available columns
    logger.info(f"Available columns: {source_df.columns}")

    # Create DynamicFrame from the validated DataFrame
    raw_dyf = DynamicFrame.fromDF(source_df, glue_context, "raw_dyf")

    # Validate that the DynamicFrame contains data
    raw_count = raw_dyf.count()
    logger.info(f"Initial record count (DynamicFrame): {raw_count}")

    if raw_count == 0:
        logger.error("DynamicFrame contains no data rows after conversion from DataFrame")
        job.commit()
        sys.exit(1)

    # Log the DynamicFrame schema for debugging
    logger.info(f"DynamicFrame schema: {raw_dyf.schema()}")

    # 2. Basic cleanup / transformation

    # a) Keep only a subset of useful columns
    columns_to_keep = [
        "ReportYear",
        "StateName",
        "CountyName",
        "MeasureName",
        "MeasureType",
        "Value",
        "Unit",
        "StratificationLevel",
        "DataOrigin"
        "MonitorOnly"
    ]

    # Get existing columns safely
    existing_cols = raw_dyf.toDF().columns
    columns_to_keep = [c for c in columns_to_keep if c in existing_cols]

    if not columns_to_keep:
        logger.error(f"None of the specified columns exist in the source data. Available columns: {existing_cols}")
        raise ValueError(f"None of the specified columns exist in the source data. Available columns: {existing_cols}")
    
    missing_columns = set(columns_to_keep) - set(existing_cols)
    if missing_columns:
        logger.warning(f"Some specified columns are missing from the source data: {missing_columns}")


    trimmed_dyf = raw_dyf.select_fields(columns_to_keep)
    logger.info(f"Columns kept: {columns_to_keep}")

    # b) Convert to Spark DataFrame and drop rows with nulls in key fields
    df = trimmed_dyf.toDF()

     # Validate that the DataFrame contains columns
    if len(df.columns) == 0:
         raise ValueError("Transformed DataFrame contains no columns. Check the column selection logic.")
    
    logger.info(f"Columns in transformed DataFrame: {df.columns}")
    
    key_columns = ["ReportYear", "StateName", "CountyName", "Value"]
    df = df.dropna(subset=key_columns)
    logger.info(f"Dropping nulls from key columns: {key_columns}")

    cleaned_count = df.count()
    logger.info(f"Record count after dropping nulls (DataFrame): {cleaned_count}")

    # If all records were filtered out, don't try to write an empty frame
    if cleaned_count == 0:
        logger.warn("No data left after filtering/cleanup - nothing to write to target location.")
        job.commit()
        sys.exit(0)

    # c) Type casting
    df = df.withColumn("ReportYear", col("ReportYear").cast("int"))
    df = df.withColumn("Value", col("Value").cast("double"))
    
    # ----------------- SCHEMA VALIDATION BEFORE CREATING FINAL DYNAMICFRAME -----------------
    # (per recommendation: validate schema before DynamicFrame.fromDF)

    if len(df.columns) == 0:
        raise Exception("Transformed DataFrame contains no columns - check transformation logic and source data")

    logger.info(f"Columns in transformed DataFrame: {df.columns}")

    # Convert back to DynamicFrame
    transformed_dyf = DynamicFrame.fromDF(df, glue_context, "transformed_dyf")

    # ----------------- VALIDATION BEFORE WRITE -----------------

    # Intermediate validation for debugging transformations
    print("Schema after transformation:", transformed_dyf.schema())
    print("Sample records:")
    transformed_dyf.toDF().show(5)

    # Schema validation on final DynamicFrame
    if not transformed_dyf.toDF().columns:
        raise ValueError("DynamicFrame is empty - no columns found in schema")

    # Data presence validation
    row_count = transformed_dyf.count()
    if row_count == 0:
        raise ValueError("DynamicFrame contains no data rows")

    # 3. Load: only write when schema + data are valid
    logger.info(f"Writing {row_count} records to {output_path} as parquet.")
    glue_context.write_dynamic_frame.from_options(
        frame=transformed_dyf,
        connection_type="s3",
        connection_options={"path": output_path},
        format="parquet"  # change to "csv" if you prefer
    )

    logger.info("ETL job completed successfully.")
    job.commit()

except Exception as e:
    logger.error(f"ETL job failed: {str(e)}")
    job.commit()
    raise
