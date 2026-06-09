import os
import sys
import subprocess
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

_INSIDE_CONTAINER = bool(os.environ.get("SPARK_HOME")) and os.path.exists("/opt/spark")
if not _INSIDE_CONTAINER:
    _CONTAINER = os.getenv("SPARK_CONTAINER", "c5_spark_master")
    _SCRIPT = "/opt/spark/work-dir/03_spark_baseline.py"
    
    cmd = [
        "docker", "exec", _CONTAINER, 
        "/opt/spark/bin/spark-submit", 
        "--master", "spark://spark-master:7077", 
        "--packages", "org.apache.hadoop:hadoop-aws:3.4.1",
        "--conf", "spark.jars.ivy=/tmp/.ivy2",
        "--conf", "spark.hadoop.fs.s3a.connection.request.timeout=60000",
        "--conf", "spark.hadoop.fs.s3a.connection.duration.mapping.enabled=false",
        _SCRIPT
    ]
    print(f"[spark] dispatching into container {_CONTAINER} ...")
    sys.exit(subprocess.run(cmd).returncode)

def main():
    print("[spark] Starting Population Spark Batch Job...")
    spark = SparkSession.builder \
        .appName("Population-Batch") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .config("spark.hadoop.fs.s3a.connection.request.timeout", "60000") \
        .config("spark.hadoop.fs.s3a.connection.duration.mapping.enabled", "false") \
        .config("spark.hadoop.fs.s3a.connection.timeout", "60000") \
        .config("spark.hadoop.fs.s3a.connection.idle.time", "60000") \
        .config("spark.hadoop.fs.s3a.connection.ttl", "30000") \
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "30") \
        .config("spark.hadoop.fs.s3a.attempts.maximum", "10") \
        .config("spark.sql.ansi.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.executor.memory", "512m") \
        .config("spark.executor.memoryOverhead", "200m") \
        .config("spark.driver.memory", "512m") \
        .config("spark.python.worker.faulthandler.enabled", "true") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Read from S3 path (Make sure files exist or handle the exception safely)
        df = spark.read.json("s3a://population-lake/raw/stream_counts/*.json")
        print(f"[spark] Analyzing {df.count()} population stream windows.")

        # Note: If this fails on workers, upload this CSV to MinIO and change path to s3a://...
        metrics = spark.read.csv(
            "file:/opt/spark/work-dir/data/world_bank_metrics.csv",
            header=True,
            inferSchema=True,
        )

        counts = df.groupBy("country").agg(
            F.sum(F.when(F.col("event_type") == "BIRTH", F.col("event_count")).otherwise(0)).alias("births"),
            F.sum(F.when(F.col("event_type") == "DEATH", F.col("event_count")).otherwise(0)).alias("deaths"),
            F.max("window_end").alias("last_window_end"),
        )

        summary = counts.withColumn("net_change", F.col("births") - F.col("deaths")) \
            .join(metrics, counts.country == metrics.country_name, "left") \
            .drop(metrics.country_name)

        summary.show()

        print("[spark] Overwriting gold parquet summary ...")
        summary.write.mode("overwrite").parquet("s3a://population-lake/gold/population_summary.parquet")
        print("[spark] Success.")
        
    except Exception as e:
        print(f"[spark] Error executing batch job: {e}")
        print(f"[spark] Ensure MinIO is accessible at minio:9000 and contains population-lake bucket")
        raise e

if __name__ == "__main__":
    main()