"""
MinIO'ya Log Yükleme Betiği - ÖDEV
==================================

Bu betik, oluşturulan log dosyalarını MinIO'ya yüklemek için kullanılacaktır.

GÖREV:
------
Aşağıdaki işlemleri gerçekleştiren kodu yazmalısınız:

1. MinIO'ya Bağlantı Kurma:
   - Minio client kullanarak MinIO'ya bağlanın
   - Bağlantı ayarları aşağıda verilmiştir

2. Bucket Oluşturma:
   - MinIO üzerinde bucket oluşturun
   - Bucket zaten varsa hata vermesin

3. Log Dosyalarını Bulma:
   - logs/ klasöründeki tüm .json dosyalarını bulun
   - Path ve glob kullanabilirsiniz

4. Dosyaları Yükleme:
   - Her log dosyasını MinIO'ya yükleyin
   - İlerleme çubuğu gösterin (tqdm kullanarak)
   - Hata durumunda devam edin, diğer dosyaları yüklemeye devam edin

5. Doğrulama:
   - Yüklenen dosyaları listeleyin
   - Özet bilgi verin (kaç dosya yüklendi, nerede)

İPUCU:
------
- MinIO client: from minio import Minio
- Hata yönetimi: from minio.error import S3Error
- Dosya bulma: from pathlib import Path
- İlerleme: from tqdm import tqdm
- MinIO metodları: client.bucket_exists(), client.make_bucket(), client.fput_object()
"""

import os
from minio import Minio
from minio.error import S3Error
from pathlib import Path
from tqdm import tqdm

# ============================================
# MinIO Yapılandırması (HAZIR - DEĞİŞTİRME)
# ============================================
# Docker ağı içindeyken endpoint olarak 'minio:9000', hosttan çalışırken ortam değişkeni kullanılır
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin123"
MINIO_BUCKET = "logs"
MINIO_SECURE = False

# Log dosyalarının bulunduğu dizin
LOGS_DIR = "logs"

# ============================================
# BURADAN İTİBAREN SİZİN GÖREVİNİZ
# ============================================

def upload_to_minio():
    """
    Log dosyalarını MinIO'ya yükle
    
    TODO: Bu fonksiyonu tamamlayın
    """
    # 1. MinIO istemcisini oluşturun
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE
    )
    print(f"✅ MinIO'ya bağlantı kuruldu: {MINIO_ENDPOINT}")
    
    # Bağlantıyı test et
    try:
        client.list_buckets()
        print(f"✅ MinIO bağlantısı başarıyla doğrulandı")
    except Exception as e:
        print(f"❌ MinIO bağlantı hatası: {e}")
        return
    
    # 2. Bucket var mı kontrol et, yoksa oluştur
    try:
        if not client.bucket_exists(MINIO_BUCKET):
            print(f"📦 bucket oluşturuluyor...")
            client.make_bucket(MINIO_BUCKET)
            print(f"✅ {MINIO_BUCKET} adlı bucket oluşturuldu!")
        else:
            print(f"📦 {MINIO_BUCKET} adlı bucket zaten mevcut")
    except S3Error as e:
            print(f"❌ Bucket oluşturma hatası: {e}")
            return

    # 3. Yüklenecek log dosyalarını bulun
    logs_dir = Path(LOGS_DIR)
    log_files = list(logs_dir.glob("*.json"))

    if not log_files:
        print("❌ .json log dosyası bulunamadı! Lütfen log üretici scripti çalıştırınız!")
        return

    print("Yükleme başlatılıyor...")

    # 4. Her dosyayı MinIO'ya yükleyin
    upload_count = 0
    for log_file in tqdm(log_files, desc="Dosyalar MinIO'ya yükleniyor", unit="dosya"):
        try:
            obj_name = log_file.name
            client.fput_object(MINIO_BUCKET, obj_name, str(log_file))
            upload_count +=1
        except S3Error as e:
            print(f"❌ Yükleme Hatası: '{obj_name}' yüklenemedi: {e}")

    print(f"✅ Yükleme tamamlandı!")

    # 5. Yükleme sonucunu doğrulayın ve rapor edin
    try:
        objects = client.list_objects(MINIO_BUCKET)
        print("\n📁 MinIO'ya yüklenen dosyalar:")
        for obj in objects:
            print(f" - {obj.object_name}")
    except S3Error as e:
        print(f"⚠️ MinIO hatası: {e}")
    except Exception as e:
        print(f"⚠️ MinIO'ya yüklenen dosyalar listelenemedi: {e}")

    print("\n" + "="*70)
    print(f"📌 MinIO'ya yüklenmesi gereken toplam dosya sayısı : {len(log_files)}")
    print(f"📌 Başarıyla yüklenen dosya sayısı : {upload_count}")
    print(f"📁 {upload_count}/{len(log_files)} dosya yüklenmiştir.")
    print(f"📌 Yüklenen dosyaların bulunduğu bucket : {MINIO_BUCKET}")
    print("\n" + "="*70)

    pass


if __name__ == "__main__":
    try:
        upload_to_minio()
    except Exception as e:
        print(f"❌ Hata oluştu: {e}")