"""
Spark Analiz Sonuçlarını HBase'e Yükle
=======================================
Bu betik, Spark analizinden çıkan sonuçları (HDFS/Parquet'te saklanan)
HBase tablolarına yükler. Böylece hızlı sorgulama ve gerçek zamanlı erişim sağlanır.
"""

import happybase
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

try:
    from .schema import HBASE_SCHEMA
except ImportError:
    # Yedek şema tanımı (eğer schema.py yoksa)
    HBASE_SCHEMA = {
        "response_metrics": {"cf": ["metrics"]},
        "service_errors": {"cf": ["stats"]},
        "region_traffic": {"cf": ["traffic"]},
        "hourly_traffic": {"cf": ["traffic"]},
        "top_users": {"cf": ["user"]}
    }

import sys
import time

class Config:
    """HBase'e yükleme için yapılandırma sınıfı"""
    
    
    STORAGE_TYPE = "hdfs"  
    
    # HBase Ayarları
    HBASE_HOST = "hbase"
    HBASE_PORT = 9090
    
    # MinIO Ayarları
    MINIO_ENDPOINT = "http://minio:9000"
    MINIO_ACCESS_KEY = "minioadmin"
    MINIO_SECRET_KEY = "minioadmin123"
    MINIO_RESULTS_PATH = "s3a://analytics/results"
    
    # HDFS Ayarları
    HDFS_RESULTS_PATH = "hdfs://namenode:9000/analytics/results"
    
  
    TABLES = HBASE_SCHEMA

# ====================================
# HBase Functions
# ====================================
def connect_to_hbase(config):
    """Thrift ile HBase'e bağlan"""
    print(f"\n{'='*60}")
    print(f"📡 HBase'e bağlanılıyor: {config.HBASE_HOST}:{config.HBASE_PORT}")
    print(f"{'='*60}")
    
    try:
        connection = happybase.Connection(
            host=config.HBASE_HOST,
            port=config.HBASE_PORT,
            timeout=30000
        )
        print("✅ HBase bağlantısı başarılı")
        return connection
    except Exception as e:
        print(f"❌ HBase bağlantı hatası Docker Containerlarını kontrol edin: {e}")
        sys.exit(1)

def create_tables(connection, config):
    """HBase tabloları yoksa oluştur"""
    print(f"\n{'='*60}")
    print("🔧 HBase Tabloları Oluşturuluyor")
    print(f"{'='*60}")
    try:
        
        existing_tables = [t.decode('utf-8') for t in connection.tables()]
        
        for table_name, table_def in config.TABLES.items():
            if table_name in existing_tables:
                print(f"   ℹ️  Tablo zaten var: {table_name}")
            else:
              
                families = {cf: dict() for cf in table_def["cf"]}
                connection.create_table(table_name, families)
                print(f"   ✅ Tablo oluşturuldu: {table_name}")
                
    except Exception as e:
        print(f"❌ Tablo oluşturma hatası: {e}")
    
    
  

def delete_tables(connection, config):
    """Var olan tabloları sil (temiz başlamak için)"""
    print(f"\n{'='*60}")
    print("🗑️  Var Olan Tablolar Siliniyor")
    print(f"{'='*60}")
    
    existing_tables = [t.decode('utf-8') for t in connection.tables()]
    
    for table_name in config.TABLES.keys():
        if table_name in existing_tables:
            try:
                connection.delete_table(table_name, disable=True)
                print(f"✅ Tablo silindi: {table_name}")
            except Exception as e:
                print(f"❌ Tablo silinirken hata ({table_name}): {e}")

# ====================================
# Spark Functions
# ====================================
def create_spark_session(config):
    """HDFS/MinIO okumak için Spark oturumu oluştur"""
    builder = SparkSession.builder \
        .appName("HBaseLoader") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.memory", "1g")
    
    
    if config.STORAGE_TYPE == "minio":
        builder = builder \
            .config("spark.jars.packages", 
                   "org.apache.hadoop:hadoop-aws:3.3.4,"
                   "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
            .config("spark.hadoop.fs.s3a.endpoint", config.MINIO_ENDPOINT) \
            .config("spark.hadoop.fs.s3a.access.key", config.MINIO_ACCESS_KEY) \
            .config("spark.hadoop.fs.s3a.secret.key", config.MINIO_SECRET_KEY) \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
            .config("spark.hadoop.fs.s3a.aws.credentials.provider", 
                   "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    
   
    elif config.STORAGE_TYPE == "hdfs":
        builder = builder \
            .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
    
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    
    return spark

def load_and_insert_data(spark, connection, config):
    """Veriyi HDFS'den yükle ve HBase'e ekle"""
    print(f"\n{'='*60}")
    print("📥 HDFS'den Veri Yükleniyor ve HBase'e Ekleniyor")
    print(f"{'='*60}")
    
    total_records = 0
    
    # 1. Load Response Metrics
    if load_response_metrics(spark, connection, config):
        total_records += 1
    
    # 2. Load Service Errors
    if load_service_errors(spark, connection, config):
        total_records += 1
    
    # 3. Load Region Traffic
    if load_region_traffic(spark, connection, config):
        total_records += 1
    
    # 4. Load Hourly Traffic
    if load_hourly_traffic(spark, connection, config):
        total_records += 1
    
    # 5. Load Top Users
    if load_top_users(spark, connection, config):
        total_records += 1
    
    print(f"\n✅ {total_records} sonuç kümesi HBase'e yüklendi")

def load_response_metrics(spark, connection, config):
    """Yanıt süresi metriklerini HBase'e yükle"""
    table_name = "response_metrics"
    base_path = config.MINIO_RESULTS_PATH if config.STORAGE_TYPE == "minio" else config.HDFS_RESULTS_PATH
    path = f"{base_path}/response_time_metrics"
    
    print(f"\n📊 {table_name} yükleniyor...")
    try:
        # HDFS/MinIO'dan Parquet oku
        df = spark.read.parquet(path)
        table = connection.table(table_name)
        
        # Verileri topla
        rows = df.collect()
        
        with table.batch() as batch:
            for idx, row in enumerate(rows):
                row_key = f"{row.endpoint}_{idx}".encode('utf-8')
                
            
                p95_val = getattr(row, 'p95', getattr(row, 'p95_response_time', 0))
                p99_val = getattr(row, 'p99', getattr(row, 'p99_response_time', 0))

                batch.put(row_key, {
                    b'metrics:endpoint': str(row.endpoint).encode('utf-8'),
                    b'metrics:request_count': str(row.request_count).encode('utf-8'),
                    b'metrics:avg_response_time': str(row.avg_response_time).encode('utf-8'),
                    b'metrics:median_response_time': str(row.median_response_time).encode('utf-8'),
                    b'metrics:p95_response_time': str(p95_val).encode('utf-8'),
                    b'metrics:p99_response_time': str(p99_val).encode('utf-8')
                })
        
        print(f"   ✅ {len(rows)} satır eklendi.")
        return True
        
    except Exception as e:
        print(f"   ⚠️  Hata veya veri bulunamadı ({path}): {e}")
        return False
    
   

def load_service_errors(spark, connection, config):
    """Servis hata istatistiklerini HBase'e yükle"""
    table_name = "service_errors"
    base_path = config.MINIO_RESULTS_PATH if config.STORAGE_TYPE == "minio" else config.HDFS_RESULTS_PATH
    path = f"{base_path}/service_errors"
    
    print(f"\n📊 {table_name} yükleniyor...")
    try:
        df = spark.read.parquet(path)
        table = connection.table(table_name)
        rows = df.collect()
        
        with table.batch() as batch:
            for row in rows:
                row_key = str(row.service).encode('utf-8')
                
                batch.put(row_key, {
                    b'stats:service': str(row.service).encode('utf-8'),
                    b'stats:total_requests': str(row.total_requests).encode('utf-8'),
                    b'stats:error_count': str(row.error_count).encode('utf-8'),
                    b'stats:warn_count': str(row.warn_count).encode('utf-8'),
                    b'stats:error_rate': str(row.error_rate).encode('utf-8'),
                    b'stats:warn_rate': str(row.warn_rate).encode('utf-8')
                })
                
        print(f"   ✅ {len(rows)} satır eklendi.")
        return True
    except Exception as e:
        print(f"   ⚠️  Hata veya veri bulunamadı ({path}): {e}")
        return False
    
  
    

def load_region_traffic(spark, connection, config):
    """Bölge trafik verisini HBase'e yükle"""
    table_name = "region_traffic"
    base_path = config.MINIO_RESULTS_PATH if config.STORAGE_TYPE == "minio" else config.HDFS_RESULTS_PATH
    path = f"{base_path}/region_traffic"
    
    print(f"\n📊 {table_name} yükleniyor...")
    try:
        df = spark.read.parquet(path)
        table = connection.table(table_name)
        rows = df.collect()
        
        with table.batch() as batch:
            for row in rows:
                row_key = str(row.region).encode('utf-8')
                
                batch.put(row_key, {
                    b'traffic:region': str(row.region).encode('utf-8'),
                    b'traffic:request_count': str(row.request_count).encode('utf-8'),
                    b'traffic:avg_response_time': str(row.avg_response_time).encode('utf-8')
                })
                
        print(f"   ✅ {len(rows)} satır eklendi.")
        return True
    except Exception as e:
        print(f"   ⚠️  Hata veya veri bulunamadı ({path}): {e}")
        return False
    
    


def load_hourly_traffic(spark, connection, config):
    """Saatlik trafik verisini HBase'e yükle"""
    table_name = "hourly_traffic"
    base_path = config.MINIO_RESULTS_PATH if config.STORAGE_TYPE == "minio" else config.HDFS_RESULTS_PATH
    path = f"{base_path}/hourly_traffic"
    
    print(f"\n📊 {table_name} yükleniyor...")
    try:
        df = spark.read.parquet(path)
        table = connection.table(table_name)
        rows = df.collect()
        
        with table.batch() as batch:
            for row in rows:
              
                hour_str = f"{row.hour:02d}"
                row_key = f"hour_{hour_str}".encode('utf-8')
                
                batch.put(row_key, {
                    b'traffic:hour': str(row.hour).encode('utf-8'),
                    b'traffic:request_count': str(row.request_count).encode('utf-8'),
                    b'traffic:avg_response_time': str(row.avg_response_time).encode('utf-8')
                })
                
        print(f"   ✅ {len(rows)} satır eklendi.")
        return True
    except Exception as e:
        print(f"   ⚠️  Hata veya veri bulunamadı ({path}): {e}")
        return False
    
  
  

def load_top_users(spark, connection, config):
    """En çok istek yapan kullanıcıları HBase'e yükle"""
    table_name = "top_users"
    base_path = config.MINIO_RESULTS_PATH if config.STORAGE_TYPE == "minio" else config.HDFS_RESULTS_PATH
    path = f"{base_path}/top_users"
    
    print(f"\n📊 {table_name} yükleniyor...")
    try:
        df = spark.read.parquet(path)
        table = connection.table(table_name)
        
       
        rows = df.collect()
        
        with table.batch() as batch:
            for idx, row in enumerate(rows):
               
                rank = idx + 1
                row_key = f"user_{row.user_id}".encode('utf-8')
                
                batch.put(row_key, {
                    b'user:user_id': str(row.user_id).encode('utf-8'),
                    b'user:request_count': str(row.request_count).encode('utf-8'),
                    b'user:rank': str(rank).encode('utf-8')
                })
                
        print(f"   ✅ {len(rows)} satır eklendi.")
        return True
    except Exception as e:
        print(f"   ⚠️  Hata veya veri bulunamadı ({path}): {e}")
        return False
    
    
 

def show_sample_data(connection, config):
    """HBase tablolarından örnek veri göster"""
    print(f"\n{'='*60}")
    print("📋 HBase Tablolarından Örnek Veri")
    print(f"{'='*60}")
    try:
        for table_name in config.TABLES.keys():
            print(f"\n--- Tablo: {table_name} ---")
            table = connection.table(table_name)
            
            # İlk 3 kaydı getir
            count = 0
            for key, data in table.scan(limit=3):
                row_key = key.decode('utf-8')
                print(f"Key: {row_key}")
                for col, val in data.items():
                    print(f"  {col.decode('utf-8')}: {val.decode('utf-8')}")
                count += 1
            
            if count == 0:
                print("  (Tablo boş)")
                
    except Exception as e:
        print(f"❌ Örnek veri gösterilirken hata: {e}")
    
   

# ====================================
# Main Execution
# ====================================
def main():
    """Ana çalıştırma fonksiyonu - HBase bağlantı testi"""
    print("\n" + "="*60)
    print("🚀 HBASE BAĞLANTI TESTİ BAŞLIYOR")
    print("="*60)
    
    start_time = time.time()
    config = Config()
    
    # HBase'e bağlan
    connection = connect_to_hbase(config)
    
    try:
        # Var olan tabloları sil
        delete_tables(connection, config)
    
        # Tabloları oluştur
        create_tables(connection, config)
        
        # Spark oturumu oluştur
        print(f"\nDepolama Tipi: {config.STORAGE_TYPE.upper()}")
        spark = create_spark_session(config)
        
        # Veriyi yükle ve ekle
        load_and_insert_data(spark, connection, config)
        
        # Örnek veri göster
        show_sample_data(connection, config)
        

    
        # Var olan tabloları listele
        print(f"\n{'='*60}")
        print("📋 Mevcut HBase Tabloları")
        print(f"{'='*60}")
        
        tables = [t.decode('utf-8') for t in connection.tables()]
        if tables:
            for idx, table_name in enumerate(tables, 1):
                print(f"   {idx}. {table_name}")
        else:
            print("   (Henüz tablo yok)")
        
        execution_time = time.time() - start_time
        
        print("\n" + "="*60)
        print("✅ YÜKLEME BAŞARILI")
        print("="*60)
        print(f"⏱️  Toplam Çalışma Süresi: {execution_time:.2f} saniye")
        print("🌐 HBase Web Arayüzü: http://localhost:16010")
        print("\n💡 İpucu: Diğer fonksiyonları TODO'lardan implement ederek veri yükleme yapabilirsiniz")
        
    except Exception as e:
        print(f"\n❌ Bağlantı testi sırasında hata: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    
    finally:
        connection.close()
        print("\n🔌 HBase bağlantısı kapatıldı")

if __name__ == "__main__":
    main()
