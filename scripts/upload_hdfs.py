"""
HDFS'ye Log Yükleme Betiği - ÖDEV
==================================

Bu betik, oluşturulan log dosyalarını HDFS'ye yüklemek için kullanılacaktır.

GÖREV:
------
Aşağıdaki işlemleri gerçekleştiren kodu yazmalısınız:

1. HDFS'ye Bağlantı Kurma:
   - InsecureClient kullanarak HDFS'ye bağlanın
   - Bağlantı ayarları aşağıda verilmiştir

2. Dizin Oluşturma:
   - HDFS üzerinde hedef dizini oluşturun
   - Dizin zaten varsa hata vermesin

3. Log Dosyalarını Bulma:
   - logs/ klasöründeki tüm .json dosyalarını bulun
   - Path ve glob kullanabilirsiniz

4. Dosyaları Yükleme:
   - Her log dosyasını HDFS'ye yükleyin
   - İlerleme çubuğu gösterin (tqdm kullanarak)
   - Hata durumunda devam edin, diğer dosyaları yüklemeye devam edin

5. Doğrulama:
   - Yüklenen dosyaları listeleyin
   - Özet bilgi verin (kaç dosya yüklendi, nerede)

İPUCU:
------
- HDFS client: from hdfs import InsecureClient
- Dosya bulma: from pathlib import Path
- İlerleme: from tqdm import tqdm
- HDFS metodları: client.makedirs(), client.write(), client.list()
"""

import os
from hdfs import InsecureClient
from pathlib import Path
from tqdm import tqdm

# ============================================
# HDFS Yapılandırması (HAZIR - DEĞİŞTİRME)
# ============================================
# Docker ağı içindeyken 'namenode', hosttan çalışırken 'localhost' kullanılır
HDFS_URL = os.getenv("HDFS_URL", "http://namenode:9870")
HDFS_USER = "root"
HDFS_PATH = "/logs/raw"

# Log dosyalarının bulunduğu dizin
LOGS_DIR = "logs"

# ============================================
# BURADAN İTİBAREN SİZİN GÖREVİNİZ
# ============================================

def upload_to_hdfs():
    """
    Log dosyalarını HDFS'ye yükle
    
    TODO: Bu fonksiyonu tamamlayın
    """
    # 1. HDFS istemcisini oluşturun
    client = InsecureClient(HDFS_URL, user=HDFS_USER)
    print(f"✅ HDFS'ye bağlantı kuruldu: {HDFS_URL}")
    
    # Bağlantıyı test et
    try:
        client.status('/')
        print(f"✅ HDFS bağlantısı başarıyla doğrulandı")
    except Exception as e:
        print(f"❌ HDFS bağlantı hatası: {e}")
        return
    
    # 2. HDFS'de hedef dizini oluşturun
    try:
        if not client.status(HDFS_PATH, strict=False): 
            client.makedirs(HDFS_PATH)
            print("📂 Hedef dizin oluşturuldu.")
        else:
            print("📂 Hedef dizin zaten bulunuyor.")
    except Exception as e:
        print(f"❌ Hedef dizin oluşturulurken bir hata oluştu: {e}")
        return


    # 3. Yüklenecek log dosyalarını bulun
    logs_dir = Path(LOGS_DIR)
    log_files = list(logs_dir.glob("*.json"))

    if not log_files:
        print("❌ .json log dosyası bulunamadı! Lütfen önce log üretici scripti çalıştırınız!")
        return
    print("Yükleme başlatılıyor...")

    # 4. Her dosyayı HDFS'ye yükleyin
    upload_count = 0
    for log_file in tqdm(log_files, desc="Dosyalar HDFS'e yükleniyor", unit="dosya"):
        try:
            hdfs_file_path = f"{HDFS_PATH}/{log_file.name}"
            with log_file.open("rb") as f:
                client.write(hdfs_file_path, data=f, overwrite=True)
            upload_count +=1
        except Exception as e:
            print(f"\n⚠️ ({log_file.name}) dosyası yüklenemedi: {e}")

    print(f"✅ Yükleme tamamlandı!")

    # 5. Yükleme sonucunu doğrulayın ve rapor edin
    try:
        hdfs_uploaded_files = client.list(HDFS_PATH)
        print("\n📁 HDFS'e yüklenen dosyalar:", hdfs_uploaded_files)
    except Exception as e:
        print(f"⚠️ HDFS'e yüklenen dosyalar listelenemedi: {e}")

    print("\n" + "="*70)
    print(f"📌 HDFS'e yüklenmesi gereken toplam dosya sayısı : {len(log_files)}")
    print(f"📌 Başarıyla yüklenen dosya sayısı : {upload_count}")
    print(f"📁 {upload_count}/{len(log_files)} dosya yüklenmiştir.")
    print(f"📌 Yüklenen dosyaların bulunduğu dizin : {HDFS_PATH}")
    print("\n" + "="*70)


    pass


if __name__ == "__main__":
    try:
        upload_to_hdfs()
    except Exception as e:
        print(f"❌ Hata oluştu: {e}")