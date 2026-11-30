# Layer Serving — FastAPI REST Backend (`serving/`)

## Fungsi & Peran
Lapisan *Serving* menyediakan antarmuka REST API asinkron non-blocking berlatensi **< 5 ms** (SLA < 150 ms) yang menghubungkan penyimpanan HBase dan Parquet Data Lake dengan antarmuka pengguna Streamlit GIS maupun klien eksternal.

- **`main.py`**: Mendefinisikan aplikasi FastAPI lengkap dengan middleware CORS, validasi tipe Pydantic, *in-memory cache*, dan 6 endpoint utama:
  - `GET /api/v1/health`: Status kesehatan koneksi HBase, Kafka, dan Parquet Lake.
  - `GET /api/v1/hotspots/recent`: Daftar 50 titik api terkini.
  - `GET /api/v1/alerts/critical`: Daftar anomali kritis (`confidence == 'high'` & `FRP >= 20 MW`).
  - `GET /api/v1/analytics/provinces`: Peringkat jumlah titik api & total FRP per provinsi.
  - `GET /api/v1/analytics/trends`: Tren deret waktu harian.
  - `GET /api/v1/prescriptive/action-plan`: Rekomendasi alokasi helikopter *water bombing* BNPB & regu darat Manggala Agni per zona prioritas.

## Daftar Command
```bash
# 1. Jalankan server REST API pada port 8000
uvicorn serving.main:app --host 0.0.0.0 --port 8000

# 2. Jalankan server dalam mode development (auto-reload)
uvicorn serving.main:app --host 0.0.0.0 --port 8000 --reload

# 3. Uji endpoint secara langsung via curl
curl http://localhost:8000/api/v1/health
curl "http://localhost:8000/api/v1/prescriptive/action-plan?top_n=5"
```

**Dokumentasi Interaktif Swagger UI:** Buka `http://localhost:8000/docs` di browser.
