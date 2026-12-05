import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

silver_path = "s3://paypulse-lakehouse-anushka-26/silver/transactions/"
gold_path = "s3://paypulse-lakehouse-anushka-26/gold/daily_transactions/"

silver_df = spark.read.parquet(silver_path)

gold_daily_df = (
    silver_df.withColumn("ingest_date_str", F.col("ingest_date").cast("string"))
    .groupBy("ingest_date_str")
    .agg(
        F.count("*").cast("bigint").alias("txn_count"),
        F.round(F.sum("amount"), 2).cast("double").alias("total_amount"),
        F.round(F.avg("amount"), 2).cast("double").alias("avg_amount"),
    )
    .withColumnRenamed("ingest_date_str", "ingest_date")
    .orderBy("ingest_date")
)

(
    gold_daily_df.coalesce(1)
    .write.mode("overwrite")
    .parquet(gold_path)
)

job.commit()
