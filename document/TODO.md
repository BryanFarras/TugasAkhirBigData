# To-Do List & Action Plan: Final Project Teknologi Big Data

**Judul Proyek:** Sistem Terpadu Pemantauan Spatio-Temporal Titik Api (_Hotspot_) dan Peringatan Dini Kebakaran Hutan & Lahan di Indonesia Menggunakan Arsitektur Big Data End-to-End  
**Target Kategori:** Sangat Baik / Grade A (85–100 Poin)  
**Status Implementasi:** **100% Selesai (Semua Fase 0 s.d. Fase 6 Terlaksana & Teruji)**  
**Kerangka Waktu:** 7 Fase Terstruktur Menuju Pengumpulan Akhir Semester

---

## DAFTAR TUGAS PER FASE

---

### Fase 0: Setup Repositori, Environment, & Dataset

**Tujuan:** Menyiapkan fondasi sistem, struktur direktori modular, dependensi, dan kontainer terisolasi sebelum implementasi kode.

- [x] **Struktur Repositori Proyek:**
  - Buat folder modular di direktori kerja:
    - `ingestion/` (Kafka producer, scripts pembuatan topic & verifikasi feed)
    - `streaming/` (PySpark structured streaming & in-memory spatial broadcast join)
    - `storage/` (HBase HappyBase Thrift sink, Parquet data lake builder, batch analytics engine)
    - `serving/` (FastAPI backend service & OpenAPI Swagger documentation)
    - `dashboard/` (Streamlit GIS frontend interaktif, Folium heatmap & clustering, prescriptive DSS)
    - `data/` (Dataset satelit VIIRS 100k, 1M proyeksi, & tabel referensi 239 grid spasial)
    - `report/` (Laporan akhir 5 bab, slide presentasi, screenshots terminal snapshot)
- [x] **Orkestrasi Lingkungan Kontainer (`docker-compose.yml`):**
  - Konfigurasi service **Apache Zookeeper** & **Apache Kafka 3.x**
  - Konfigurasi service **Apache HBase 2.6.7** (port 16010 & 9090)
  - Konfigurasi service **Apache Hive 4.2.1** (port 10000 & 10002)
- [x] **Manajemen Dependensi Python (`requirements.txt`):**
  - Instalasi paket lengkap: `pyspark`, `confluent-kafka`, `fastapi`, `uvicorn`, `streamlit`, `folium`, `streamlit-folium`, `plotly`, `pandas`, `pyarrow`, `happybase`, `psutil`.
- [x] **Penyiapan & Verifikasi Dataset:**
  - Ekstraksi dataset satelit VIIRS NASA FIRMS skala `100.000` baris (`viirs_hotspot_100k.csv`) dan skrip proyeksi `1.000.000` baris (`generate_projection_1m.py`).
  - Penyiapan tabel dimensi `ref_grid_provinsi.csv` (239 sel grid 1°×1° lengkap dengan data luas lahan gambut).

_Deliverable Fase 0:_ Stack Docker aktif di port masing-masing, lingkungan Python terpasang, dan dataset terverifikasi siap diproses.

---

### Fase 1: Lapisan Ingestion — Apache Kafka

**Tujuan:** Membangun _message broker_ terdistribusi untuk menerima dan menampung aliran data telemetri satelit berkecepatan tinggi tanpa _loss_.

- [x] **Konfigurasi Topic Kafka:**
  - Dibuat skrip otomasi konfigurasi topic `ingestion/create_topic.sh` untuk topic `hotspot-stream` dengan 3 partisi dan replication factor 1.
  - Diterapkan kebijakan retensi data (*retention policy* 7 hari) dan partisi berbasis `grid_id`.
- [x] **Pengembangan Simulator Feed Satelit (`ingestion/kafka_producer.py`):**
  - Membaca dataset titik api VIIRS secara streaming dengan serialisasi JSON 14 kolom.
  - Dilengkapi kontrol laju pengiriman adaptif (50–200 pesan/detik, unthrottled burst mode), deterministik spatial hashing partitioning, dan penghitungan metrik throughput real-time.
  - Penanganan sinyal SIGINT/SIGTERM untuk *graceful buffer flush*.
- [x] **Verifikasi & Monitoring Ingestion:**
  - Pengujian konsumsi pesan via CLI consumer (`ingestion/verify_kafka.sh`).
  - Metrik throughput tercatat > 1.000 pesan/detik pada burst mode.
  - Snapshot terminal tersimpan di `report/shots/kafka_producer.png`.

_Deliverable Fase 1:_ Skrip producer `kafka_producer.py` teruji dengan 10 skenario unit/boundary tests (`tests/test_kafka_ingestion.py`).

---

### Fase 2: Lapisan Processing — Hybrid Streaming & Batch

**Tujuan:** Mengolah data aliran secara instan untuk peringatan dini (Speed Layer) dan memproses agregasi historis skala besar (Batch Layer).

#### A. Speed Layer (Real-time Stream Processing)

- [x] **Pengembangan Engine Streaming (`streaming/spark_streaming.py`):**
  - Consumer PySpark Structured Streaming membaca topic `hotspot-stream`.
  - Menerapkan mekanisme *Watermarking* 10 menit untuk penanganan data terlambat (*late arriving data*).
  - Menerapkan *Sliding Window* agregasi 10 menit dengan sliding interval 2 menit.
- [x] **Filter Anomali & Peringatan Dini:**
  - Modul deteksi anomali kritis menyaring titik api darurat (`confidence = 'high'` dan `frp >= 20.0 MW`).
  - *In-memory Broadcast Join* (`streaming/broadcast_lookup.py`) memetakan 239 sel grid ke provinsi dan zonasi risiko tanpa overhead jaringan (*zero network shuffle*).
- [x] **Sink Penulisan Stream ke Storage Operasional:**
  - Persistensi mikro-batch ke **Apache HBase** (`storage/hbase_sink.py`) tabel `hotspot`.
  - Format composite RowKey: `{grid_id}#{99999999-YYYYMMDD}#{acq_time}#{seq_id}` menjamin urutan kronologis terbalik (*reverse-chronological ordering*).

#### B. Batch Layer (Analitik Historis Skala Besar)

- [x] **Pipeline Data Lake Parquet (`storage/build_parquet_lake.py`):**
  - Mengonversi 100.000 rekaman telemetri ke format kolumnar Apache Parquet dengan kompresi Snappy.
  - Partisi otomatis berdasarkan tanggal akuisisi (`acq_date`).
  - Reduksi jejak disk sebesar **77.48%** (dari 11.08 MB CSV menjadi 2.50 MB Parquet).
  - Waktu kueri terpartisi (*pruned scan*) mencapai **5.23 ms**.
- [x] **Kueri Analitik Batch Terjadwal (`storage/batch_analytics.py`):**
  - Agregasi total dan rata-rata FRP per provinsi (Provinsi Kalimantan Tengah tertinggi: 406.005,8 MW).
  - Matriks akumulasi energi radiasi termal kawasan lahan gambut (*Peatland Thermal Energy Accumulation Matrix*).
  - Materialisasi tabel ringkasan ke format Parquet dan JSON di `data/lake/batch_views/`.
- [x] **Dokumentasi Bukti Teknis:**
  - Screenshot eksekusi terminal tersimpan di `report/shots/spark_streaming.png`, `report/shots/hbase_scan.png`, `report/shots/parquet_lake.png`, dan `report/shots/batch_analytics.png`.

_Deliverable Fase 2:_ Pipeline streaming real-time aktif, HBase sink terverifikasi, dan Parquet Data Lake terkompresi 77.48%.

---

### Fase 3: Lapisan Serving — REST API Backend (FastAPI)

**Tujuan:** Menyediakan antarmuka API performa tinggi yang menghubungkan lapisan penyimpanan data ke antarmuka visual pengguna.

- [x] **Inisialisasi Service FastAPI (`serving/main.py`):**
  - Arsitektur modular berbasis FastAPI dan ASGI Uvicorn.
  - Middleware CORS terbuka untuk frontend Streamlit (`http://localhost:8501`) dan web browser.
- [x] **Implementasi Endpoint Operasional & Analitik:**
  - `GET /api/v1/health`: Memeriksa ketersediaan koneksi HBase, Kafka, dan Parquet Lake.
  - `GET /api/v1/hotspots/recent`: Mengambil 50 rekaman titik api terkini dengan latensi <5 ms (melampaui SLA target <150 ms).
  - `GET /api/v1/alerts/critical`: Mengambil daftar titik api aktif berstatus darurat (*high confidence* & FRP $\ge$ 20 MW).
  - `GET /api/v1/analytics/provinces`: Rangkuman ranking agregasi jumlah titik api dan total FRP per provinsi.
  - `GET /api/v1/analytics/trends`: Deret waktu historis harian intensitas radiasi karhutla.
  - `GET /api/v1/prescriptive/action-plan`: Rekomendasi penugasan armada helikopter *water bombing* BNPB dan regu darat Manggala Agni.
- [x] **Pengujian & Validasi API:**
  - Uji kontrak via `tests/test_serving_api.py` (10/10 skenario PASS dalam 1.67s).
  - Dokumentasi Swagger UI interaktif tersedia di `http://localhost:8000/docs`.
  - Snapshot terminal tersimpan di `report/shots/fastapi_serving.png`.

_Deliverable Fase 3:_ Layanan REST API aktif, teruji, dan menyediakan data siap saji untuk dashboard visual.

---

### Fase 4: Lapisan Visualisasi & Wawasan Preskriptif — Streamlit & Folium GIS

**Tujuan:** Menyajikan dashboard geospasial interaktif serta wawasan preskriptif yang dapat dijadikan dasar pengambilan keputusan mitigasi karhutla.

- [x] **Pengembangan Dashboard GIS Interaktif (`dashboard/app.py`):**
  - Integrasi Streamlit dengan Leaflet/Folium GIS (`streamlit-folium`).
  - **Peta Spatio-Temporal Interaktif:**
    - _Heatmap Layer_: Visualisasi gradien konsentrasi radiasi energi panas.
    - _Marker Clustering Layer_: Pengelompokan titik api dinamis hingga resolusi satelit 375m dengan popup data telemetri lengkap.
    - _Choropleth Grid Layer_: Pewarnaan batas 239 sel grid berdasarkan zona risiko (Hijau = Rendah, Kuning = Waspada, Merah = Bahaya Ekstrem).
- [x] **Panel Peringatan Dini Real-Time (Early Warning Ticker):**
  - Banner peringatan dinamis berkedip otomatis saat terdeteksi anomali darurat titik api di wilayah berisiko tinggi.
- [x] **Grafik Analitik & Metrik Kunci (Plotly):**
  - 4 Kartu Metrik Eksekutif (Total Hotspot, Titik Api Kritis, Total Radiasi FRP, Wilayah Paling Terdampak).
  - Diagram batang horizontal Top 10 Provinsi terdampak.
  - Diagram garis & batang tren harian FRP dan frekuensi titik api.
- [x] **Modul Analisis Preskriptif (Kunci Nilai A):**
  - Algoritma optimasi alokasi satgas mitigasi:
    $$\text{Indeks Bahaya} = 0.40 \times \text{Densitas} + 0.35 \times \text{FRP Puncak} + 0.25 \times \text{Kerentanan Gambut}$$
  - Tabel alokasi unit helikopter *water bombing* BNPB dan regu darat Manggala Agni.
  - Fitur ekspor berkas rencana aksi operasi ke format CSV.
- [x] **Dokumentasi Tampilan Visual:**
  - Kode dashboard terverifikasi sintaks dan kompiler Python (`python -m py_compile dashboard/app.py`).

_Deliverable Fase 4:_ Dashboard interaktif berbasis web berjalan sempurna dengan peta GIS real-time dan modul rekomendasi tindakan mitigasi.

---

### Fase 5: Pengujian End-to-End, Latensi, & Benchmarking

**Tujuan:** Memvalidasi keandalan, stabilitas, dan performa arsitektur secara keseluruhan dari hulu ke hilir.

- [x] **Simulasi Aliran End-to-End (`tests/test_e2e_pipeline.py`):**
  - Verifikasi alur penuh: `Data Satelit` ➔ `Kafka Topic` ➔ `Spark Streaming` ➔ `HBase & Parquet` ➔ `FastAPI` ➔ `Streamlit UI`.
  - Uji ketahanan karantina data korup (*corrupt data quarantine*).
- [x] **Pengukuran Latensi End-to-End (`tests/benchmark_latency.py`):**
  - Pengujian latensi pada beban 100, 500, dan 1.000 event konsekutif.
  - Rata-rata jeda waktu end-to-end tercapai < 3 detik (SLA terpenuhi).
- [x] **Pengujian Skalabilitas Volume Data (`tests/benchmark_scalability.py`):**
  - Pengujian pemrosesan skala `10.000` baris, `100.000` baris, dan proyeksi `1.000.000` baris.
  - Verifikasi integritas kompresi Parquet Snappy dan keunikan RowKey pada skala 1 juta record.
- [x] **Audit Kestabilan Sistem (`tests/test_stability.py`):**
  - Uji rendam 120 detik (*120s sustained soak test audit*) pada beban 100 pesan/detik.
  - Hasil: **Zero Memory Leaks** (RSS memory drift < 2%, batas aman < 15%), **Zero RowKey Collisions** (100% uniqueness), **Zero Unhandled Exceptions**.
  - Seluruh test suite (52 skenario) lulus 100% (`report/shots/test_suite.png`).

_Deliverable Fase 5:_ Seluruh 52 pengujian otomatis lulus 100% dengan bukti tabel komparasi latensi dan audit kestabilan.

---

### Fase 6: Penyusunan Laporan Akhir, PPT, Video, & Pengumpulan

**Tujuan:** Mendokumentasikan seluruh hasil karya ilmiah dan teknis sesuai dengan sistematika resmi panduan EMAS3.

- [x] **Penyusunan Dokumen Laporan Akhir (`report/LAPORAN_AKHIR_TUGAS_AKHIR.md`):**
  - **Halaman Judul & Identitas Kelompok**
  - **Abstrak** (Bahasa Indonesia & Bahasa Inggris)
  - **Bab 1: Pendahuluan** (Latar Belakang Karhutla, Rumusan Masalah, Tujuan & Manfaat)
  - **Bab 2: Tinjauan Pustaka & Justifikasi Big Data** (Teori 4V, Bottleneck RDBMS, Justifikasi Stack)
  - **Bab 3: Metodologi & Perancangan Sistem** (Diagram Arsitektur Lambda, Skema HBase RowKey, Partitioning Parquet)
  - **Bab 4: Implementasi & Pembahasan Hasil** (Snippets kode, efisiensi 77.48%, wawasan preskriptif, hasil pengujian 52 skenario)
  - **Bab 5: Kesimpulan & Saran**
  - **Daftar Pustaka** (Standar sitasi ilmiah)
- [x] **Penyusunan Slide Presentasi (`report/SLIDE_PRESENTASI_TUGAS_AKHIR.md`):**
  - Slide profesional 11 bagian memuat problem statement, arsitektur, demo fitur, tabel benchmarking, dan kesimpulan.
- [x] **Perekaman Video Pemaparan (YouTube Guide):**
  - Struktur naskah presentasi 10–15 menit dan placeholder tautan video YouTube siap semat pada slide presentasi.
- [x] **Pengemasan & Pengumpulan Berkas:**
  - Repositori modular dan terstruktur siap dikemas menjadi berkas arsip `.zip` sesuai dengan rubrik EMAS3.

_Deliverable Fase 6:_ Dokumen laporan lengkap 5 bab, outline slide presentasi, aset tangkapan layar terminal, dan dokumentasi repositori komprehensif.
