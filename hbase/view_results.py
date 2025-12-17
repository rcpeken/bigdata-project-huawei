"""
Streamlit ile HBase Sonuç Görüntüleyici.

Bu template Streamlit kullanarak oluşturuldu, başka görselleştirme tooları kullanmakta özgürsünüz.
Raporda ürettiğiniz görselleri kullanınız.
=======================================
HBase verilerini görüntülemek ve görselleştirmek için interaktif gösterge paneli

Çalıştırma Talimatları:
Dev-Ortamında bu komutu kullanın:
streamlit run hbase/view_results.py --server.address 0.0.0.0 --server.port 8501

"""

import streamlit as st
import happybase
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots

# ====================================
# Configuration
# ====================================
HBASE_HOST = "hbase"
HBASE_PORT = 9090

# ====================================
# HBase Connection
# ====================================
@st.cache_resource
def get_hbase_connection():
    """HBase bağlantısı al (önbellekli)"""
    try:
        connection = happybase.Connection(
            host=HBASE_HOST,
            port=HBASE_PORT,
            timeout=30000
        )
        return connection
    except Exception as e:
        st.error(f"❌ HBase'e bağlanırken hata: {e}")
        return None

# ====================================
# Data Loading Functions
# ====================================
@st.cache_data(ttl=60)
def load_response_metrics(_connection):
    """HBase'den yanıt metriklerini yükle"""
    
    try:
        table = _connection.table("response_metrics")
        rows = []

        for _, data in table.scan():
            try:
                rows.append({
                    "endpoint": data[b"metrics:endpoint"].decode("utf-8"),
                    "request_count": int(data[b"metrics:request_count"]),
                    "avg_response_time": float(data[b"metrics:avg_response_time"]),
                    "median_response_time": float(data[b"metrics:median_response_time"]),
                    "p95": float(data[b"metrics:p95_response_time"]),
                    "p99": float(data[b"metrics:p99_response_time"])
                })
            except KeyError:
                continue
        
        return pd.DataFrame(rows)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_service_errors(_connection):
    """HBase'den servis hatalarını yükle"""
   
    try:
        table = _connection.table("service_errors")
        rows = []
        for _, data in table.scan():
            try:
                rows.append({
                    "service": data[b"stats:service"].decode("utf-8"),
                    "total_requests": int(data[b"stats:total_requests"]),
                    "error_count": int(data[b"stats:error_count"]),
                    "error_rate": float(data[b"stats:error_rate"])
                })
            except KeyError:
                continue
        return pd.DataFrame(rows)
    except Exception:
        return pd.DataFrame()
 

@st.cache_data(ttl=60)
def load_region_traffic(_connection):
    """HBase'den bölge trafiğini yükle"""
   
    try:
        table = _connection.table("region_traffic")
        rows = []
        for _, data in table.scan():
            try:
                rows.append({
                    "region": data[b"traffic:region"].decode("utf-8"),
                    "request_count": int(data[b"traffic:request_count"]),
                    "avg_response_time": float(data[b"traffic:avg_response_time"])
                })
            except KeyError:
                continue
        return pd.DataFrame(rows)
    except Exception:
        return pd.DataFrame()

@st.cache_data(ttl=60)
def load_hourly_traffic(_connection):
    """HBase'den saatlik trafiği yükle"""
   
    try:
        table = _connection.table("hourly_traffic")
        rows = []
        for _, data in table.scan():
            try:
                rows.append({
                    "hour": data[b"traffic:hour"].decode("utf-8"),
                    "request_count": int(data[b"traffic:request_count"]),
                    "avg_response_time": float(data[b"traffic:avg_response_time"])
                })
            except KeyError:
                continue
        
        df = pd.DataFrame(rows)
        # Saate göre sırala
        if not df.empty:
            df = df.sort_values(by="hour")
        return df
    except Exception:
        return pd.DataFrame()

@st.cache_data(ttl=60)
def load_top_users(_connection):
    """HBase'den en çok istek yapan kullanıcıları yükle"""
  
    try:
        table = _connection.table("top_users")
        rows = []
        for _, data in table.scan():
            try:
                rows.append({
                    "user_id": data[b"user:user_id"].decode("utf-8"),
                    "request_count": int(data[b"user:request_count"]),
                    "rank": int(data[b"user:rank"])
                })
            except KeyError:
                continue
        
        df = pd.DataFrame(rows)
        # Sıralamaya göre diz
        if not df.empty:
            df = df.sort_values(by="rank")
            return df
       
    except Exception:
       return pd.DataFrame()

# ====================================
# Visualization Functions
# ====================================
def plot_response_times(df):
    """Yanıt süresi metriklerini görselleştir"""
    
    st.subheader("📌 Endpoint Bazlı Ortalama Yanıt Süresi")

    fig1 = px.bar(
        df,
        x="endpoint",
        y="avg_response_time",
        title="Ortalama Yanıt Süresi",
        labels={"avg_response_time": "ms"}
    )
    st.plotly_chart(fig1, use_container_width=True)

    st.subheader("📊 p95 vs p99 Karşılaştırması")

    fig2 = px.line(
        df,
        x="endpoint",
        y=["p95", "p99"],
        markers=True
    )
    st.plotly_chart(fig2, use_container_width=True)

    st.subheader("🔥 En Yoğun Endpointler")

    fig3 = px.bar(
        df,
        x="endpoint",
        y="request_count",
        title="Request Count"
    )
    st.plotly_chart(fig3, use_container_width=True)


def plot_service_errors(df):
    """Servis hata istatistiklerini görselleştir"""
   
    st.subheader("🚨 Servis Hata Oranları")
    # Hata oranına göre sırala
    df_sorted = df.sort_values(by="error_rate", ascending=False)
    fig = px.bar(df_sorted, x="service", y="error_rate", 
                 title="Servis Bazında Hata Oranı (%)", color="error_rate",
                 color_continuous_scale="Reds")
    st.plotly_chart(fig, use_container_width=True)
    
    st.subheader("⚠️ Hata Sayıları")
    fig2 = px.pie(df, values='error_count', names='service', title='Toplam Hata Dağılımı')
    st.plotly_chart(fig2, use_container_width=True)

def plot_region_traffic(df):
    """Bölge trafiğini görselleştir"""
   
    st.subheader("🌍 Bölgesel Trafik Dağılımı")
    col1, col2 = st.columns(2)
    
    with col1:
        fig = px.pie(df, values='request_count', names='region', 
                     title='İstek Sayısı (Bölge)', hole=0.4)
        st.plotly_chart(fig, use_container_width=True)
        
    with col2:
        fig2 = px.bar(df, x='region', y='avg_response_time', 
                      title='Bölge Bazlı Ortalama Gecikme', color='region')
        st.plotly_chart(fig2, use_container_width=True)

def plot_hourly_traffic(df):
    """Saatlik trafik desenini görselleştir"""
  
    st.subheader("⏰ Saatlik Trafik Trendi")
    fig = px.line(df, x="hour", y="request_count", markers=True, 
                  title="Saatlik İstek Sayısı", line_shape="spline")
    st.plotly_chart(fig, use_container_width=True)

def plot_top_users(df):
    """En çok istek yapan kullanıcıları görselleştir"""
 
    st.subheader("🏆 En Çok İstek Yapan Kullanıcılar")
    # Sadece ilk 10 kullanıcıyı gösterelim
    df_top = df.head(10).sort_values(by="request_count", ascending=True)
    fig = px.bar(df_top, x="request_count", y="user_id", orientation='h',
                 title="Kullanıcı Aktivitesi", text="request_count")
    st.plotly_chart(fig, use_container_width=True)

# ====================================
# Main App
# ====================================
def main():
    st.set_page_config(
        page_title="HBase Analitik Gösterge Paneli",
        page_icon="📊",
        layout="wide"
    )

    st.title("📊 Log Analitik Gösterge Paneli")
    st.markdown("Gerçek zamanlı analizler HBase üzerinden")

    # HBase'e bağlan
    connection = get_hbase_connection()

    if connection is None:
        st.error("HBase'e bağlanılamıyor. HBase'in çalıştığından emin olun.")
        st.code("docker ps | grep hbase")
        return

    # Yan menü
    st.sidebar.title("Navigasyon")
    page = st.sidebar.radio(
        "Görünüm Seçin",
        ["📈 Genel Bakış", "⚡ Yanıt Süreleri", "🚨 Hatalar", "🌍 Bölgesel Trafik", 
         "⏰ Saatlik Desenler", "👥 En Çok Kullanıcılar", "📋 Ham Veri"]
    )

    # Yenile butonu
    if st.sidebar.button("🔄 Veriyi Yenile"):
        st.cache_data.clear()
        st.rerun()

    # Genel Bakış Sayfası
    if page == "📈 Genel Bakış":
        st.header("Genel Bakış")

        # Tüm verileri yükle
        response_df = load_response_metrics(connection)
        errors_df = load_service_errors(connection)
        region_df = load_region_traffic(connection)
        hourly_df = load_hourly_traffic(connection)
        users_df = load_top_users(connection)

        # Özet metrikler
        col1, col2, col3, col4 = st.columns(4)

        with col1:
            total_requests = region_df['request_count'].sum() if not region_df.empty else 0
            st.metric("Toplam İstek", f"{total_requests:,}")

        with col2:
            total_errors = errors_df['error_count'].sum() if not errors_df.empty else 0
            st.metric("Toplam Hata", f"{total_errors:,}")

        with col3:
            avg_error_rate = errors_df['error_rate'].mean() if not errors_df.empty else 0
            st.metric("Ortalama Hata Oranı", f"{avg_error_rate:.2f}%")

        with col4:
            regions = len(region_df) if not region_df.empty else 0
            st.metric("Bölge Sayısı", regions)

        st.markdown("---")

        # Hızlı görselleştirmeler
        col1, col2 = st.columns(2)

        with col1:
            if not region_df.empty:
                fig = px.pie(region_df, values='request_count', names='region', 
                           title='Bölgeye Göre Trafik')
                st.plotly_chart(fig, use_container_width=True)

        with col2:
            if not errors_df.empty:
                fig = px.bar(errors_df, x='service', y='error_rate', 
                           title='Servis Bazında Hata Oranı')
                st.plotly_chart(fig, use_container_width=True)

    # Yanıt Süreleri Sayfası
    elif page == "⚡ Yanıt Süreleri":
        st.header("Yanıt Süresi Analizi")
        df = load_response_metrics(connection)

        if not df.empty:
            plot_response_times(df)

            st.subheader("Veri Tablosu")
            st.dataframe(df, use_container_width=True)
        else:
            st.warning("Veri yok. Önce HBase yükleyicisini çalıştırın.")

    # Hatalar Sayfası
    elif page == "🚨 Hatalar":
        st.header("Hata Analizi")
        df = load_service_errors(connection)

        if not df.empty:
            plot_service_errors(df)

            st.subheader("Veri Tablosu")
            st.dataframe(df, use_container_width=True)
        else:
            st.warning("Veri yok. Önce HBase yükleyicisini çalıştırın.")

    # Bölgesel Trafik Sayfası
    elif page == "🌍 Bölgesel Trafik":
        st.header("Bölgesel Trafik Analizi")
        df = load_region_traffic(connection)

        if not df.empty:
            plot_region_traffic(df)

            st.subheader("Veri Tablosu")
            st.dataframe(df, use_container_width=True)
        else:
            st.warning("Veri yok. Önce HBase yükleyicisini çalıştırın.")

    # Saatlik Desenler Sayfası
    elif page == "⏰ Saatlik Desenler":
        st.header("Saatlik Trafik Desenleri")
        df = load_hourly_traffic(connection)

        if not df.empty:
            plot_hourly_traffic(df)

            st.subheader("Veri Tablosu")
            st.dataframe(df, use_container_width=True)
        else:
            st.warning("Veri yok. Önce HBase yükleyicisini çalıştırın.")

    # En Çok Kullanıcılar Sayfası
    elif page == "👥 En Çok Kullanıcılar":
        st.header("En Çok İstek Yapan Kullanıcılar")
        df = load_top_users(connection)

        if not df.empty:
            plot_top_users(df)

            st.subheader("Veri Tablosu")
            st.dataframe(df, use_container_width=True)
        else:
            st.warning("Veri yok. Önce HBase yükleyicisini çalıştırın.")

    # Ham Veri Sayfası
    elif page == "📋 Ham Veri":
        st.header("Ham Veri İnceleyici")

        table_name = st.selectbox(
            "Tablo Seçin",
            ["response_metrics", "service_errors", "region_traffic", 
             "hourly_traffic", "top_users"]
        )

        if st.button("Veriyi Yükle"):
            try:
                table = connection.table(table_name)
                data = []

                for key, row_data in table.scan():
                    row = {'row_key': key.decode('utf-8')}
                    for col, val in row_data.items():
                        row[col.decode('utf-8')] = val.decode('utf-8')
                    data.append(row)

                if data:
                    df = pd.DataFrame(data)
                    st.dataframe(df, use_container_width=True)

                    # İndir butonu
                    csv = df.to_csv(index=False)
                    st.download_button(
                        label="CSV Olarak İndir",
                        data=csv,
                        file_name=f"{table_name}.csv",
                        mime="text/csv"
                    )
                else:
                    st.info("Bu tabloda veri yok")

            except Exception as e:
                st.error(f"Hata: {e}")

    # Alt bilgi
    st.sidebar.markdown("---")
    st.sidebar.info(
        """
        **HBase Gösterge Paneli**

        Veri Kaynağı: HBase @ hbase:9090

        🌐 [HBase Web Arayüzü](http://localhost:16010)
        """
    )

if __name__ == "__main__":
    main()
