import sys
import boto3
from datetime import datetime
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import col, to_timestamp, current_timestamp, lit

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
JOB_NAME = args['JOB_NAME']

S3_BUCKET = "sales-data-demo11"
RAW_PATH = f"s3://{S3_BUCKET}/raw/"
PROCESSED_PATH = f"s3://{S3_BUCKET}/processed/"
METADATA_KEY = "metadata/last_load_time.txt"

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(JOB_NAME, args)

s3 = boto3.client('s3')
try:
    response = s3.get_object(Bucket=S3_BUCKET, Key=METADATA_KEY)
    last_load_time = response['Body'].read().decode('utf-8').strip()
    print(f"Last load time: {last_load_time}")
except s3.exceptions.NoSuchKey:
    last_load_time = "1900-01-01 00:00:00"

raw_df = (
    spark.read.option("header", True)
    .csv(RAW_PATH)
    .withColumn("last_updated", to_timestamp(col("last_updated"), "yyyy-MM-dd HH:mm:ss"))
)

incremental_df = raw_df.filter(col("last_updated") > lit(last_load_time))

if incremental_df.count() == 0:
    job.commit()
    sys.exit(0)

try:
    existing_df = spark.read.parquet(PROCESSED_PATH)
except Exception:
    existing_df = spark.createDataFrame([], schema=incremental_df.schema)
    
incremental_df = incremental_df.withColumn("load_timestamp", current_timestamp())


combined_df = (
    existing_df.unionByName(incremental_df)
    .orderBy(col("last_updated").desc())
    .dropDuplicates(["order_id"])
)


combined_df.write.mode("overwrite").partitionBy("region").parquet(PROCESSED_PATH)

new_watermark = incremental_df.agg({"last_updated": "max"}).collect()[0][0]

s3.put_object(
    Bucket=S3_BUCKET,
    Key=METADATA_KEY,
    Body=str(new_watermark)
)

job.commit()
