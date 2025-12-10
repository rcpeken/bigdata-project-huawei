"""
Spark Optimizasyon Teknikleri - ÖDEV ÇÖZÜMÜ
============================================
Bloom Filter, Bitset ve Broadcast Join ile log analizi optimizasyon demosu
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, broadcast
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import sys
import time
from datetime import datetime
import hashlib


# ====================================
# YAPILANDIRMA
# ====================================
class Config:
    """Optimizasyon gösterimleri için yapılandırma sınıfı - HAZIR"""

    # Depolama Yapılandırması
    STORAGE_TYPE = "hdfs"  # Seçenekler: "minio" veya "hdfs"

    # MinIO Yapılandırması
    MINIO_ENDPOINT = "http://minio:9000"
    MINIO_ACCESS_KEY = "minioadmin"
    MINIO_SECRET_KEY = "minioadmin123"
    MINIO_INPUT_PATH = "s3a://logs/raw/*.json"

    # HDFS Yapılandırması
    HDFS_INPUT_PATH = "hdfs://namenode:9000/logs/raw/*.json"

    # Optimizasyon Yapılandırması
    BLOOM_FILTER_SIZE = 1_000_000  # bit sayısı
    BLOOM_FILTER_FPP = 0.01        # teorik yanlış pozitif olasılığı

    # Test için örnek user ID'ler
    SAMPLE_USER_IDS = [1, 5, 10, 25, 50, 100, 200, 500, 999]

    # Test için örnek IP adresleri
    SAMPLE_IPS = ["192.168.1.1", "192.168.1.5", "192.168.1.10"]

    # Spark Yapılandırması
    APP_NAME = "LogOptimization"
    EXECUTOR_MEMORY = "2g"
    DRIVER_MEMORY = "1g"


# ====================================
# GÖREV 1: Bloom Filter Implementasyonu
# ====================================
class BloomFilter:
    """
    Bloom Filter - Olasılıksal Veri Yapısı
    """

    def __init__(self, size, num_hashes=3):
        """
        Bloom Filter'ı başlat
        """
        self.size = size
        self.num_hashes = num_hashes
        # Basit bit array (liste) – tüm bitler 0
        self.bit_array = [0] * size
        self.items_added = 0

    def _hash(self, item, seed):
        """
        Bir eleman için seed ile hash üret
        """
        data = f"{item}_{seed}".encode("utf-8")
        h = hashlib.md5(data).hexdigest()
        # Büyük integer'a çevir ve bit array boyutuna modulo al
        idx = int(h, 16) % self.size
        return idx

    def add(self, item):
        """
        Bloom Filter'a eleman ekle
        """
        for seed in range(self.num_hashes):
            idx = self._hash(item, seed)
            self.bit_array[idx] = 1
        self.items_added += 1

    def contains(self, item):
        """
        Eleman Bloom Filter'da var mı kontrol et
        True: Muhtemelen var (false positive olabilir)
        False: Kesinlikle yok
        """
        for seed in range(self.num_hashes):
            idx = self._hash(item, seed)
            if self.bit_array[idx] == 0:
                return False
        return True

    def get_stats(self):
        """
        Bloom Filter istatistiklerini hesapla
        """
        bits_set = sum(self.bit_array)
        fill_ratio = bits_set / self.size if self.size > 0 else 0.0
        return {
            "size_bits": self.size,
            "size_bytes_approx": self.size / 8.0,
            "num_hashes": self.num_hashes,
            "bits_set": bits_set,
            "fill_ratio": fill_ratio,
            "items_added": self.items_added,
        }


# ====================================
# GÖREV 2: IP Bitset Implementasyonu
# ====================================
class IPBitset:
    """
    IP Adresi Bitset - Bellek Dostu Bitmap
    192.168.1.0 - 192.168.1.255 aralığı için
    """

    def __init__(self):
        """
        256 elemanlı Bitset başlat (192.168.1.0 - 192.168.1.255)
        """
        self.bitset = [0] * 256

    def _ip_to_index(self, ip):
        """
        IP adresini index'e çevir (son oktet)
        Örnek: "192.168.1.42" -> 42
        """
        try:
            parts = ip.split(".")
            last = parts[-1]
            idx = int(last)
            if 0 <= idx <= 255:
                return idx
            return None
        except Exception:
            return None
    
    def add(self, ip):
        """
        Bitset'e IP adresi ekle
        """
        idx = self._ip_to_index(ip)
        if idx is not None:
            self.bitset[idx] = 1

    def contains(self, ip):
        """
        IP adresi Bitset'te var mı kontrol et
        """
        idx = self._ip_to_index(ip)
        if idx is None:
            return False
        return self.bitset[idx] == 1

    def get_stats(self):
        """
        Bitset istatistiklerini hesapla
        """
        ips_registered = sum(self.bitset)
        memory_bytes = len(self.bitset) * 1  # basit varsayım: 1 eleman ~ 1 byte
        return {
            "total_slots": len(self.bitset),
            "ips_registered": ips_registered,
            "memory_bytes_approx": memory_bytes,
        }


# ====================================
# Yardımcı Fonksiyonlar - HAZIR
# ====================================
def create_spark_session(config):
    """Spark oturumu oluştur ve yapılandır - HAZIR, değiştirmeyin"""
    builder = SparkSession.builder \
        .appName(config.APP_NAME) \
        .config("spark.executor.memory", config.EXECUTOR_MEMORY) \
        .config("spark.driver.memory", config.DRIVER_MEMORY)

    # Configure for MinIO/S3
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

    # Configure for HDFS
    elif config.STORAGE_TYPE == "hdfs":
        builder = builder \
            .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    return spark


def load_logs(spark, config):
    """JSON loglarını depodan yükle - HAZIR, değiştirmeyin"""
    print("\n" + "="*60)
    print("📥 LOG'LAR YÜKLENİYOR")
    print("="*60)

    input_path = config.MINIO_INPUT_PATH if config.STORAGE_TYPE == "minio" else config.HDFS_INPUT_PATH
    print(f"Depolama Tipi: {config.STORAGE_TYPE.upper()}")
    print(f"Girdi Yolu: {input_path}")

    schema = StructType([
        StructField("timestamp", StringType(), True),
        StructField("service", StringType(), True),
        StructField("endpoint", StringType(), True),
        StructField("level", StringType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("ip", StringType(), True),
        StructField("region", StringType(), True),
        StructField("response_time", IntegerType(), True),
        StructField("status_code", IntegerType(), True),
        StructField("error_code", StringType(), True),
        StructField("message", StringType(), True),
    ])

    df = spark.read.schema(schema).json(input_path)
    df.cache()

    total_records = df.count()
    print(f"\n✅ {total_records:,} kayıt yüklendi")

    return df


# ====================================
# GÖREV 3: Bloom Filter Demonstrasyonu
# ====================================
def demonstrate_bloom_filter(df, config):
    """user_id sorgulamalarında Bloom Filter optimizasyonunu göster"""
    print("\n" + "="*60)
    print("🔍 BLOOM FILTER OPTİMİZASYONU")
    print("="*60)

    # 1. Bloom Filter oluştur ve doldur
    print("\n1. Bloom Filter oluşturuluyor ve user_id'ler ekleniyor...")
    bloom = BloomFilter(size=config.BLOOM_FILTER_SIZE, num_hashes=3)

    # Distinct user_id'leri al (bizim veride 0-999 arası 1000 user var)
    start_time = time.time()
    user_ids = [row.user_id for row in df.select("user_id").distinct().collect() if row.user_id is not None]
    for uid in user_ids:
        bloom.add(uid)
    build_time = time.time() - start_time

    stats = bloom.get_stats()
    print(f"➡ Toplam farklı user_id sayısı      : {len(user_ids)}")
    print(f"➡ Bloom Filter oluşturma süresi    : {build_time:.4f} sn")
    print(f"➡ Bloom Filter bit boyutu         : {stats['size_bits']:,} bit (~{stats['size_bytes_approx'] / 1024:.2f} KB)")
    print(f"➡ Set edilen bit sayısı           : {stats['bits_set']:,}")
    print(f"➡ Doldurma oranı (fill_ratio)     : {stats['fill_ratio']*100:.2f}%")

    # 2. Bloom Filter sorguları test ediliyor
    print("\n2. Bloom Filter üyelik testleri...")
    test_ids = config.SAMPLE_USER_IDS + [9999, 10000, 50000]

    false_positives = 0
    true_negatives = 0
    true_positives = 0

    for uid in test_ids:
        bf_result = bloom.contains(uid)
        # Gerçek kontrol (Spark üzerinde)
        real_exists = df.filter(col("user_id") == uid).limit(1).count() > 0

        status = ""
        if bf_result and real_exists:
            true_positives += 1
            status = "✅ Doğru Pozitif"
        elif (not bf_result) and (not real_exists):
            true_negatives += 1
            status = "✅ Doğru Negatif"
        elif bf_result and (not real_exists):
            false_positives += 1
            status = "⚠ Yanlış Pozitif"
        else:
            # Bloom filter yanlış negatif üretmemeli
            status = "❌ Yanlış Negatif (Bloom için beklenmez!)"

        print(f"user_id={uid:5d} -> Bloom: {str(bf_result):5s}, Gerçek: {str(real_exists):5s}  [{status}]")

    fp_rate = false_positives / (false_positives + true_negatives) if (false_positives + true_negatives) > 0 else 0.0
    print(f"\n➡ Yanlış Pozitif Sayısı     : {false_positives}")
    print(f"➡ Yanlış Pozitif Oranı (≈) : {fp_rate*100:.2f}%")

    # 3. Performans Karşılaştırması: Bloom Filter ön filtre vs Doğrudan Sorgu
    print("\n3. Performans Karşılaştırması: Standart Sorgu vs Bloom Filter Destekli Sorgu")

    query_ids = config.SAMPLE_USER_IDS + [9999, 10000, 50000]

    # Standart sorgu: Direkt Spark filter + isin
    start = time.time()
    standard_count = df.filter(col("user_id").isin(query_ids)).count()
    standard_time = time.time() - start

    # Bloom destekli sorgu: önce Bloom ile olası user_id'leri filtrele
    candidate_ids = [uid for uid in query_ids if bloom.contains(uid)]
    start = time.time()
    if candidate_ids:
        bloom_count = df.filter(col("user_id").isin(candidate_ids)).count()
    else:
        bloom_count = 0
    bloom_time = time.time() - start

    print(f"➡ Standart Sorgu Süresi           : {standard_time:.4f} sn (count={standard_count})")
    print(f"➡ Bloom Filter Destekli Sorgu     : {bloom_time:.4f} sn (count={bloom_count})")
    if bloom_time > 0:
        speedup = standard_time / bloom_time
        print(f"➡ Hızlanma Oranı (speedup)        : {speedup:.2f}x")
    else:
        print("➡ Bloom süresi 0'a çok yakın, speedup hesaplanamadı.")

    return {
        "standard_time": standard_time,
        "optimized_time": bloom_time,
        "false_positive_rate": fp_rate,
        "bloom_memory_bytes": stats["size_bytes_approx"],
    }


# ====================================
# GÖREV 4: Bitset Demonstrasyonu
# ====================================
def demonstrate_bitset(df, config):
    """IP adresi filtrelemede Bitset optimizasyonunu göster"""
    print("\n" + "="*60)
    print("🎯 BITSET OPTİMİZASYONU")
    print("="*60)

    # 1. Bitset oluştur ve doldur
    print("\n1. IP Bitset oluşturuluyor ve IP'ler ekleniyor...")
    ip_bitset = IPBitset()

    start_time = time.time()
    ips = [row.ip for row in df.select("ip").distinct().collect() if row.ip is not None]
    for ip in ips:
        ip_bitset.add(ip)
    build_time = time.time() - start_time

    stats = ip_bitset.get_stats()
    print(f"➡ Toplam farklı IP sayısı          : {len(ips)}")
    print(f"➡ Bitset oluşturma süresi         : {build_time:.4f} sn")
    print(f"➡ Slot sayısı (0-255)             : {stats['total_slots']}")
    print(f"➡ Kayıtlı IP sayısı               : {stats['ips_registered']}")
    print(f"➡ Tahmini bellek kullanımı        : {stats['memory_bytes_approx']} byte (~{stats['memory_bytes_approx']/1024:.2f} KB)")

    # 2. Bitset sorguları test ediliyor
    print("\n2. Bitset üyelik testleri...")
    test_ips = config.SAMPLE_IPS + ["192.168.1.100", "192.168.1.200", "10.0.0.1"]
    for ip in test_ips:
        bs_result = ip_bitset.contains(ip)
        real_exists = df.filter(col("ip") == ip).limit(1).count() > 0
        status = "✅"
        if bs_result != real_exists:
            status = "❌ (Tutarsız!)"
        print(f"ip={ip:15s} -> Bitset: {str(bs_result):5s}, Gerçek: {str(real_exists):5s} {status}")

    # 3. Performans Karşılaştırması
    print("\n3. Performans Karşılaştırması: Standart Filtre vs Bitset Destekli Sorgu")

    perf_test_ips = config.SAMPLE_IPS + ["192.168.1.100", "192.168.1.200", "10.0.0.1"]

    # Standart: her IP için direkt Spark filter
    start = time.time()
    for ip in perf_test_ips:
        df.filter(col("ip") == ip).count()
    standard_time = time.time() - start

    # Bitset destekli: önce Bitset kontrolü, yoksa Spark'a gitme
    start = time.time()
    for ip in perf_test_ips:
        if ip_bitset.contains(ip):
            df.filter(col("ip") == ip).count()
        else:
            # üyelik yoksa Spark'a hiç sorgu atılmıyor
            pass
    bitset_time = time.time() - start

    print(f"➡ Standart Filtre Süresi          : {standard_time:.4f} sn")
    print(f"➡ Bitset Destekli Filtre Süresi   : {bitset_time:.4f} sn")
    if bitset_time > 0:
        speedup = standard_time / bitset_time
        print(f"➡ Hızlanma Oranı (speedup)        : {speedup:.2f}x")
    else:
        print("➡ Bitset süresi 0'a çok yakın, speedup hesaplanamadı.")

    return {
        "standard_time": standard_time,
        "optimized_time": bitset_time,
        "bitset_memory_bytes": stats["memory_bytes_approx"],
    }


# ====================================
# GÖREV 5: Broadcast Join Demonstrasyonu
# ====================================
def demonstrate_broadcast_join(df, spark):
    """Broadcast join optimizasyonunu göster"""
    print("\n" + "="*60)
    print("📡 BROADCAST JOIN OPTİMİZASYONU")
    print("="*60)

    print("\n1. Servis Metadata Lookup Tablosu oluşturuluyor...")
    service_meta_data = [
        ("auth-service", "Authentication & Login"),
        ("order-service", "Order Management"),
        ("payment-service", "Payment Gateway"),
        ("inventory-service", "Stock & Inventory"),
    ]
    meta_df = spark.createDataFrame(service_meta_data, ["service", "description"])
    meta_df.show(truncate=False)

    # 2. Normal Join
    print("\n2. Normal Join (Broadcast YOK)...")
    start = time.time()
    joined_regular = df.join(meta_df, on="service", how="left")
    # bir iş tetiklemek için basit bir agg
    count_regular = joined_regular.count()
    regular_time = time.time() - start
    print(f"➡ Normal Join Süresi              : {regular_time:.4f} sn (count={count_regular})")

    # 3. Broadcast Join
    print("\n3. Broadcast Join (Küçük tablo broadcast ediliyor)...")
    start = time.time()
    joined_broadcast = df.join(broadcast(meta_df), on="service", how="left")
    count_broadcast = joined_broadcast.count()
    broadcast_time = time.time() - start
    print(f"➡ Broadcast Join Süresi           : {broadcast_time:.4f} sn (count={count_broadcast})")

    # 4. Performans Karşılaştırması
    print("\n4. Performans Karşılaştırması:")
    if broadcast_time > 0:
        speedup = regular_time / broadcast_time
        print(f"➡ Hızlanma Oranı (speedup)        : {speedup:.2f}x")
    else:
        print("➡ Broadcast süresi 0'a çok yakın, speedup hesaplanamadı.")

    return {
        "regular_join_time": regular_time,
        "broadcast_join_time": broadcast_time,
    }


# ====================================
# Ana Çalıştırma
# ====================================
def main():
    """Ana çalıştırma fonksiyonu"""
    print("\n" + "="*60)
    print("🚀 SPARK OPTİMİZASYON TEKNİKLERİ - ÖDEV")
    print("="*60)
    print(f"Başlangıç Zamanı: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')} UTC")

    start_time = time.time()
    config = Config()

    spark = None
    try:
        # Spark oturumu oluştur
        spark = create_spark_session(config)
        df = load_logs(spark, config)

        # Optimizasyon demonstrasyonlarını çalıştır
        bloom_metrics = demonstrate_bloom_filter(df, config)
        bitset_metrics = demonstrate_bitset(df, config)
        join_metrics = demonstrate_broadcast_join(df, spark)

        execution_time = time.time() - start_time
        print(f"\n⏱️  Toplam Çalışma Süresi: {execution_time:.2f} saniye")

        # Ödev raporu için küçük özet
        print("\n" + "="*60)
        print("📊 ÖZET TABLO İÇİN METRİKLER")
        print("="*60)
        print(f"Standart user_id sorgu süresi      : {bloom_metrics['standard_time']:.4f} sn")
        print(f"Bloom Filter ile user_id sorgusu   : {bloom_metrics['optimized_time']:.4f} sn")
        print(f"Bloom Yanlış Pozitif Oranı (≈)     : {bloom_metrics['false_positive_rate']*100:.2f}%")
        print(f"Bloom Bellek Kullanımı (≈)         : {bloom_metrics['bloom_memory_bytes']/1024:.2f} KB")

        print(f"\nStandart IP filtre süresi          : {bitset_metrics['standard_time']:.4f} sn")
        print(f"Bitset ile IP filtre süresi        : {bitset_metrics['optimized_time']:.4f} sn")
        print(f"Bitset Bellek Kullanımı (≈)        : {bitset_metrics['bitset_memory_bytes']/1024:.4f} KB")

        print(f"\nNormal Join Süresi                 : {join_metrics['regular_join_time']:.4f} sn")
        print(f"Broadcast Join Süresi              : {join_metrics['broadcast_join_time']:.4f} sn")

        print("\n" + "="*60)
        print("✅ OPTİMİZASYON DEMOSU TAMAMLANDI")
        print("="*60)

    except Exception as e:
        print(f"\n❌ Hata: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

    finally:
        if spark is not None:
            spark.stop()
        print("\n🛑 İşlem tamamlandı")


if __name__ == "__main__":
    main()
