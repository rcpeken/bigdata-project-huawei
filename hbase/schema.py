"""
HBase Tablo Şema Tanımları
==========================
Bu dosya, Spark analizinden gelen verilerin HBase'e nasıl eşleneceğini tanımlar.
Her tablo için isim, kolon aileleri (CF) ve beklenen kolonlar listelenir.
"""

HBASE_SCHEMA = {
    # Response Metrics Table: Endpoint bazlı ortalama yanıt süreleri, trafik bilgisi
    "response_metrics": {
        # 'metrics' kolon ailesi: Yanıt süresi metriklerini tutar
        "cf": ["metrics"],
        # Row Key Seçimi: endpoint_0000X (Örn: endpoint_00001)
        "columns": [
            "endpoint",
            "request_count",
            "avg_response_time",
            "median_response_time",
            "p95_response_time",
            "p99_response_time"
        ]
    },

    # Service Errors Table: Servis bazlı hata/uyarı oranları
    "service_errors": {
        # 'stats' kolon ailesi: İstatistiksel metrikleri tutar
        "cf": ["stats"],
        # Row Key Seçimi: service-name (Örn: auth-service)
        "columns": [
            "service",
            "total_requests",
            "error_count",
            "warn_count",
            "error_rate",
            "warn_rate"
        ]
    },

    # Region Traffic Table: Bölge bazlı trafik ve performans
    "region_traffic": {
        # 'traffic' kolon ailesi: Coğrafi trafik bilgilerini tutar
        "cf": ["traffic"],
        # Row Key Seçimi: region (Örn: us-east)
        "columns": [
            "region",
            "request_count",
            "avg_response_time"
        ]
    },

    # Hourly Traffic Table: Saatlik genel trafik ve performans
    "hourly_traffic": {
        # 'traffic' kolon ailesi: Saatlik trafik bilgilerini tutar
        "cf": ["traffic"],
        # Row Key Seçimi: hour_XX (Örn: hour_14)
        "columns": [
            "hour",
            "request_count",
            "avg_response_time"
        ]
    },

    # Top Users Table: En aktif kullanıcılar
    "top_users": {
        # 'user' kolon ailesi: Kullanıcı metriklerini tutar
        "cf": ["user"],
        # Row Key Seçimi: user_XXX (Örn: user_123)
        "columns": [
            "user_id",
            "request_count"
            # Not: Rank kolonunu kodda (load_data.py) dinamik olarak eklemiştik,
            # şemada sabit bir kolon olarak listelemeye gerek yok.
        ]
    }
}