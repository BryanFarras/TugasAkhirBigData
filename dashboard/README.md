# Layer Visualisasi & Preskriptif — Streamlit GIS Dashboard (`dashboard/`)

## Fungsi & Peran
Lapisan *Visualization & Decision Support System (DSS)* menyajikan antarmuka web interaktif bagi pemangku kepentingan (BNPB & Manggala Agni KLHK) untuk memantau sebaran titik api nasional dan mengambil keputusan mitigasi secara preskriptif.

- **`app.py`**:
  - **Early Warning System Ticker:** Banner peringatan aktif ketika terdeteksi anomali ekstrem (`high` & `FRP >= 20 MW`).
  - **4 Kartu KPI Eksekutif:** Total Hotspot, Anomali Kritis, Radiasi Termal Kumulatif (MW), dan Wilayah Paling Terdampak.
  - **Peta Interaktif Folium Multi-Layer:** Menggabungkan basemap OpenStreetMap, *Thermal Heatmap*, *Marker Cluster* resolusi 375m, serta *Choropleth Grid* 239 sel kerawanan.
  - **Grafik Analitik Plotly:** Peringkat Top 10 Provinsi Terdampak dan Tren Harian Radiasi Termal (FRP).
  - **Modul Analisis Preskriptif:** Menghitung prioritas bahaya (`0,40 * Densitas + 0,35 * Puncak FRP + 0,25 * Kerentanan Gambut`) dan merekomendasikan alokasi unit helikopter *water bombing* BNPB, regu darat Manggala Agni, kapasitas air bom (liter), beserta tombol ekspor **CSV**.

## Daftar Command
```bash
# 1. Jalankan Dashboard Streamlit pada port 8501
streamlit run dashboard/app.py --server.address 0.0.0.0 --server.port 8501 --server.headless true

# 2. Cek validitas sintaks Python tanpa menjalankan server
python3 -m py_compile dashboard/app.py
```

**Akses Dashboard:** Buka `http://localhost:8501` di browser. *(Disarankan menjalankan layanan FastAPI pada port `8000` terlebih dahulu untuk mode Live REST API).*

## Membuat Instance Baru (Jika Diperlukan Fresh / Terpisah)
Jika port `8501` sudah digunakan atau ingin menjalankan instance Streamlit terpisah (misal untuk demo paralel atau terhubung ke instance FastAPI port `8001`):

```bash
# Menjalankan instance Streamlit baru pada port 8502 yang terhubung ke API port 8001
SERVING_API_URL=http://localhost:8001/api/v1 \
  streamlit run dashboard/app.py --server.address 0.0.0.0 --server.port 8502 --server.headless true
```
