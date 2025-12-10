"""
Spark Analiz Görevi - Log Analitik Hattı
=========================================
Bu betik uygulama logları üzerinde kapsamlı analizler yapar.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, count, sum as spark_sum, min as spark_min, max as spark_max,
    percentile_approx, when, hour, to_timestamp, countDistinct
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import time
from datetime import datetime
import sys

# ====================================
# Configuration
# ====================================
class Config:
    STORAGE_TYPE = "hdfs"  # "minio" veya "hdfs"

    MINIO_ENDPOINT = "http://minio:9000"
    MINIO_ACCESS_KEY = "minioadmin"
    MINIO_SECRET_KEY = "minioadmin"
    MINIO_INPUT_PATH = "s3a://logs/raw/*.json"
    OUTPUT_PATH_MINIO = "s3a://analytics/results"

    HDFS_INPUT_PATH = "hdfs://namenode:9000/logs/raw/*.json"
    OUTPUT_PATH_HDFS = "hdfs://namenode:9000/analytics/results"

    APP_NAME = "LogAnalytics"
    EXECUTOR_MEMORY = "3g"
    DRIVER_MEMORY = "2g"


# ====================================
# Spark Session Initialization
# ====================================
def create_spark_session(config):
    builder = SparkSession.builder \
        .appName(config.APP_NAME) \
        .config("spark.executor.memory", config.EXECUTOR_MEMORY) \
        .config("spark.driver.memory", config.DRIVER_MEMORY)

    if config.STORAGE_TYPE == "minio":
        builder = builder \
            .config("spark.jars.packages",
                    "org.apache.hadoop:hadoop-aws:3.3.4,"
                    "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
            .config("spark.hadoop.fs.s3a.endpoint", config.MINIO_ENDPOINT) \
            .config("spark.hadoop.fs.s3a.access.key", config.MINIO_ACCESS_KEY) \
            .config("spark.hadoop.fs.s3a.secret.key", config.MINIO_SECRET_KEY) \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")

    elif config.STORAGE_TYPE == "hdfs":
        builder = builder.config(
            "spark.hadoop.dfs.client.use.datanode.hostname", "true"
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ====================================
# Load Logs
# ====================================
def load_logs(spark, config):
    print("\n📥 LOG'LAR YÜKLENİYOR...")

    input_path = config.MINIO_INPUT_PATH if config.STORAGE_TYPE == "minio" else config.HDFS_INPUT_PATH

    schema = StructType([
        StructField("timestamp", StringType(), True),
        StructField("service", StringType(), True),
        StructField("endpoint", StringType(), True),
        StructField("level", StringType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("ip", StringType(), True),
        StructField("region", StringType(), True),
        StructField("response_time", IntegerType(), True),
        StructField("status", IntegerType(), True),
        StructField("error_code", StringType(), True),
        StructField("message", StringType(), True)
    ])

    start = time.time()

    df = spark.read.schema(schema).json(input_path)
    df = df.withColumn("timestamp", to_timestamp(col("timestamp"))) \
           .withColumn("hour", hour(col("timestamp")))

    df.cache()
    total = df.count()

    print(f"✅ {total:,} kayıt yüklendi")
    print(f"⏱ Yükleme Süresi: {time.time()-start:.2f} saniye")

    return df


# ====================================
# Response Time Analysis
# ====================================
def analyze_response_times(df):
    print("\n📊 ENDPOINT BAZINDA YANIT SÜRESİ ANALİZİ")

    return df.groupBy("endpoint").agg(
        count("*").alias("request_count"),
        avg("response_time").alias("avg_response_time"),
        percentile_approx("response_time", 0.5).alias("median_response_time"),
        percentile_approx("response_time", 0.95).alias("p95_response_time"),
        percentile_approx("response_time", 0.99).alias("p99_response_time"),
        spark_min("response_time").alias("min_response_time"),
        spark_max("response_time").alias("max_response_time")
    ).orderBy(col("request_count").desc())


# ====================================
# Error Analysis
# ====================================
def analyze_errors(df):
    print("\n❗ HATA ANALİZİ ÇALIŞIYOR")

    service_errors = df.groupBy("service").agg(
        count("*").alias("total_requests"),
        spark_sum(when(col("level") == "ERROR", 1).otherwise(0)).alias("error_count"),
        spark_sum(when(col("level") == "WARN", 1).otherwise(0)).alias("warn_count")
    ).withColumn(
        "error_rate", col("error_count") / col("total_requests")
    ).withColumn(
        "warn_rate", col("warn_count") / col("total_requests")
    )

    endpoint_errors = df.groupBy("endpoint").agg(
        count("*").alias("total_requests"),
        spark_sum(when(col("level") == "ERROR", 1)).alias("error_count")
    ).withColumn("error_rate", col("error_count") / col("total_requests"))

    error_distribution = df.groupBy("error_code") \
        .agg(count("*").alias("occurrence_count")) \
        .orderBy(col("occurrence_count").desc())

    hourly_errors = df.groupBy("hour").agg(
        count("*").alias("total_requests"),
        spark_sum(when(col("level") == "ERROR", 1)).alias("error_count")
    ).withColumn(
        "error_rate", col("error_count") / col("total_requests")
    )

    return {
        "service_errors": service_errors,
        "endpoint_errors": endpoint_errors,
        "error_distribution": error_distribution,
        "hourly_errors": hourly_errors
    }


# ====================================
# Traffic Analysis
# ====================================
def analyze_traffic(df):
    print("\n🌍 TRAFİK ANALİZİ BAŞLIYOR")

    region_traffic = df.groupBy("region").agg(
        count("*").alias("request_count"),
        avg("response_time").alias("avg_response_time")
    )

    service_traffic = df.groupBy("service").agg(
        count("*").alias("request_count"),
        countDistinct("user_id").alias("unique_users"),
        avg("response_time").alias("avg_response_time")
    )

    top_users = df.groupBy("user_id").agg(
        count("*").alias("request_count")
    ).orderBy(col("request_count").desc()).limit(20)

    top_ips = df.groupBy("ip").agg(
        count("*").alias("request_count"),
        countDistinct("user_id").alias("unique_users")
    ).orderBy(col("request_count").desc()).limit(20)

    hourly_traffic = df.groupBy("hour").agg(
        count("*").alias("request_count"),
        avg("response_time").alias("avg_response_time")
    )

    return {
        "region_traffic": region_traffic,
        "service_traffic": service_traffic,
        "top_users": top_users,
        "top_ips": top_ips,
        "hourly_traffic": hourly_traffic
    }


# ====================================
# Status Codes
# ====================================
def analyze_status_codes(df):
    print("\n🔢 HTTP DURUM KODU ANALİZİ")

    status_distribution = df.groupBy("status").agg(
        count("*").alias("count")
    )

    total = df.count()
    status_distribution = status_distribution.withColumn(
        "percentage", col("count") / total
    )

    endpoint_status = df.groupBy("endpoint", "status").agg(
        count("*").alias("count")
    )

    return {
        "status_distribution": status_distribution,
        "endpoint_status": endpoint_status
    }


# ====================================
# User Behavior
# ====================================
def analyze_user_behavior(df):
    print("\n👤 KULLANICI DAVRANIŞ ANALİZİ")

    return df.groupBy("user_id").agg(
        count("*").alias("total_requests"),
        countDistinct("endpoint").alias("unique_endpoints"),
        avg("response_time").alias("avg_response_time"),
        spark_sum(when(col("level") == "ERROR", 1).otherwise(0)).alias("error_count"),
        countDistinct("ip").alias("unique_ips")
    ).withColumn(
        "error_rate", col("error_count") / col("total_requests")
    )


# ====================================
# Save Results
# ====================================
def save_results(results, config):
    print("\n💾 SONUÇLAR KAYDEDİLİYOR...")

    base = config.OUTPUT_PATH_MINIO if config.STORAGE_TYPE == "minio" else config.OUTPUT_PATH_HDFS

    for name, df in results.items():
        path = f"{base}/{name}"
        print(f"→ {name}: {path}")

        df.write.mode("overwrite").parquet(path)


# ====================================
# Summary
# ====================================
def generate_summary_report(df, start):
    print("\n📌 GENEL ÖZET RAPORU")

    total = df.count()
    errors = df.filter(col("level") == "ERROR").count()
    warns = df.filter(col("level") == "WARN").count()
    users = df.select("user_id").distinct().count()
    ips = df.select("ip").distinct().count()
    avg_rt = df.select(avg("response_time")).first()[0]

    duration = time.time() - start

    print(f"Toplam İstek: {total:,}")
    print(f"Hatalar: {errors:,}")
    print(f"Uyarılar: {warns:,}")
    print(f"Benzersiz Kullanıcı: {users:,}")
    print(f"Benzersiz IP: {ips:,}")
    print(f"Ortalama Yanıt Süresi: {avg_rt:.2f} ms")
    print(f"Toplam Süre: {duration:.2f} sn")
    print(f"İşleme Hızı: {total / duration:,.0f} kayıt/sn")


# ====================================
# Main
# ====================================
def main():
    print("\n🚀 LOG ANALİZ HATTI BAŞLIYOR")
    print(f"Başlangıç: {datetime.utcnow()}")

    start = time.time()
    config = Config()

    spark = create_spark_session(config)
    df = load_logs(spark, config)

    response = analyze_response_times(df)
    errors = analyze_errors(df)
    traffic = analyze_traffic(df)
    status = analyze_status_codes(df)
    user = analyze_user_behavior(df)

    results = {
        "response_time_metrics": response,
        "service_errors": errors["service_errors"],
        "endpoint_errors": errors["endpoint_errors"],
        "error_distribution": errors["error_distribution"],
        "hourly_errors": errors["hourly_errors"],
        "region_traffic": traffic["region_traffic"],
        "service_traffic": traffic["service_traffic"],
        "top_users": traffic["top_users"],
        "top_ips": traffic["top_ips"],
        "hourly_traffic": traffic["hourly_traffic"],
        "status_distribution": status["status_distribution"],
        "endpoint_status": status["endpoint_status"],
        "user_behavior": user
    }

    save_results(results, config)
    generate_summary_report(df, start)

    print("\n✅ ANALİZ TAMAMLANDI")
    spark.stop()


if __name__ == "__main__":
    main()
