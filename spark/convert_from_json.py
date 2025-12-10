"""
==================================================
JSON'dan Parquet/ORC'ye Dönüştürme - Çalışır Tam Kod
==================================================

Bu uygulama JSON loglarını hem HDFS hem MinIO üzerinde
Parquet ve ORC formatlarına dönüştürür ve performanslarını
karşılaştırır.

Yapılandırma için sadece Config.STORAGE_TYPE'i değiştir:
"hdfs" veya "minio"
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import col, to_timestamp
import time
from datetime import datetime
import sys


# ====================================
# Yapılandırma
# ====================================
class Config:
    """Dönüştürme görevi için yapılandırma sınıfı"""

    # Depolama Tipi: "hdfs" veya "minio"
    STORAGE_TYPE = "minio"   # ilk çalıştırma için HDFS
   # STORAGE_TYPE = "minio"  # ikinci çalıştırma için MinIO

    # MinIO Ayarları
    MINIO_ENDPOINT = "http://minio:9000"
    MINIO_ACCESS_KEY = "minioadmin"
    MINIO_SECRET_KEY = "minioadmin123"
    MINIO_INPUT_PATH = "s3a://logs/*.json"
    MINIO_PARQUET_OUTPUT = "s3a://parquet/logs"
    MINIO_ORC_OUTPUT = "s3a://orc/logs"

    # HDFS Ayarları
    HDFS_INPUT_PATH = "hdfs://namenode:9000/logs/raw/*.json"
    HDFS_PARQUET_OUTPUT = "hdfs://namenode:9000/logs/parquet"
    HDFS_ORC_OUTPUT = "hdfs://namenode:9000/logs/orc"

    # Spark
    APP_NAME = "JSON_to_Parquet_ORC_Converter"
    EXECUTOR_MEMORY = "3g"
    DRIVER_MEMORY = "2g"

    # Sıkıştırma
    PARQUET_COMPRESSION = "snappy"
    ORC_COMPRESSION = "snappy"


# ====================================
# Spark Session
# ====================================
def create_spark_session(config):
    builder = (
        SparkSession.builder
        .appName(config.APP_NAME)
        .config("spark.executor.memory", config.EXECUTOR_MEMORY)
        .config("spark.driver.memory", config.DRIVER_MEMORY)
        .config("spark.sql.parquet.compression.codec", config.PARQUET_COMPRESSION)
        .config("spark.sql.orc.compression.codec", config.ORC_COMPRESSION)
    )

    if config.STORAGE_TYPE == "minio":
        builder = (
            builder
            .config("spark.jars.packages",
                    "org.apache.hadoop:hadoop-aws:3.3.4,"
                    "com.amazonaws:aws-java-sdk-bundle:1.12.262")
            .config("spark.hadoop.fs.s3a.endpoint", config.MINIO_ENDPOINT)
            .config("spark.hadoop.fs.s3a.access.key", config.MINIO_ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.secret.key", config.MINIO_SECRET_KEY)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        )
    else:  # HDFS
        builder = builder.config("spark.hadoop.dfs.client.use.datanode.hostname", "true")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ====================================
# JSON Yükleme
# ====================================
def load_json_logs(spark, config):
    input_path = (
        config.MINIO_INPUT_PATH if config.STORAGE_TYPE == "minio"
        else config.HDFS_INPUT_PATH
    )

    schema = StructType([
        StructField("timestamp", StringType(), True),
        StructField("service", StringType(), True),
        StructField("endpoint", StringType(), True),
        StructField("level", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("ip", StringType(), True),
        StructField("region", StringType(), True),
        StructField("response_time", IntegerType(), True),
        StructField("status", IntegerType(), True),
        StructField("error_code", StringType(), True),
        StructField("message", StringType(), True),
    ])

    print("\n📥 JSON logları yükleniyor...")
    start = time.time()

    df = spark.read.schema(schema).json(input_path)
    df = df.withColumn("timestamp", to_timestamp(col("timestamp")))
    df.cache()

    count = df.count()
    print(f"📊 Toplam kayıt: {count:,}")
    print(f"⏱ Yükleme süresi: {time.time() - start:.2f} sn")

    df.show(5)
    return df


# ====================================
# Parquet
# ====================================
def convert_to_parquet(spark, df, config):
    output = (
        config.MINIO_PARQUET_OUTPUT if config.STORAGE_TYPE == "minio"
        else config.HDFS_PARQUET_OUTPUT
    )

    print("\n📦 Parquet'e dönüştürülüyor...")
    start = time.time()

    df.write.mode("overwrite").parquet(output)

    duration = time.time() - start
    print(f"⏱ Parquet yazma süresi: {duration:.2f} sn")

    verify = spark.read.parquet(output)
    print(f"📦 Parquet kayıt sayısı: {verify.count():,}")


# ====================================
# ORC
# ====================================
def convert_to_orc(spark, df, config):
    output = (
        config.MINIO_ORC_OUTPUT if config.STORAGE_TYPE == "minio"
        else config.HDFS_ORC_OUTPUT
    )

    print("\n📦 ORC'ye dönüştürülüyor...")
    start = time.time()

    df.write.mode("overwrite").orc(output)

    duration = time.time() - start
    print(f"⏱ ORC yazma süresi: {duration:.2f} sn")

    verify = spark.read.orc(output)
    print(f"📦 ORC kayıt sayısı: {verify.count():,}")


# ====================================
# Karşılaştırma
# ====================================
def compare_formats(spark, config, original_count):
    paths = {
        "json": config.HDFS_INPUT_PATH if config.STORAGE_TYPE=="hdfs" else config.MINIO_INPUT_PATH,
        "parquet": config.HDFS_PARQUET_OUTPUT if config.STORAGE_TYPE=="hdfs" else config.MINIO_PARQUET_OUTPUT,
        "orc": config.HDFS_ORC_OUTPUT if config.STORAGE_TYPE=="hdfs" else config.MINIO_ORC_OUTPUT,
    }

    print("\n📊 FORMAT KARŞILAŞTIRMASI")

    results = []

    for fmt, path in paths.items():
        start = time.time()
        df = (
            spark.read.json(path) if fmt=="json"
            else spark.read.parquet(path) if fmt=="parquet"
            else spark.read.orc(path)
        )
        count = df.count()
        duration = time.time() - start
        results.append((fmt, count, duration))

    print("\nFORMAT | KAYIT | SÜRE(sn) | KAYIT/saniye")
    for fmt, count, duration in results:
        print(f"{fmt:6} | {count:6} | {duration:8.2f} | {count/duration:10.0f}")


# ====================================
# Main
# ====================================
def main():
    print("\n🚀 JSON → Parquet/ORC Dönüştürme Başlıyor")
    start_time = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')
    print(f"Başlangıç zamanı: {start_time}\n")

    config = Config()

    spark = create_spark_session(config)
    df = load_json_logs(spark, config)
    original_count = df.count()

    convert_to_parquet(spark, df, config)
    convert_to_orc(spark, df, config)
    compare_formats(spark, config, original_count)

    spark.stop()
    print("\n🎉 Tüm işlemler başarıyla tamamlandı!\n")


if __name__ == "__main__":
    main()
