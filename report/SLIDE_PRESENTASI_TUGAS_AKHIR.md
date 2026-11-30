# SLIDE PRESENTASI TUGAS AKHIR TEKNOLOGI BIG DATA
## Sistem Terpadu Pemantauan Spatio-Temporal Titik Api (*Hotspot*) dan Peringatan Dini Kebakaran Hutan & Lahan di Indonesia Menggunakan Arsitektur Big Data End-to-End

**Berkas PowerPoint Resmi:** `PPT_Tugas_Akhir_Kelompok6.pptx` (15 Slide Widescreen 16:9)  
**Kelompok 6:**
- **Muhammad Bryan Farras** (2306230975)
- **Mirza Adi Raffiansyah** (2306210323)
- **Calvin Wirathama Katoroy** (2306242395)
- **Salim** (2306204604)

---

### SLIDE 1: Judul & Identitas Kelompok 6
- **Judul:** Sistem Terpadu Pemantauan Spatio-Temporal Titik Api (*Hotspot*) & Peringatan Dini Karhutla Nasional
- **Tech Stack:** Apache Kafka 3.x • PySpark Structured Streaming 4.2 • Apache HBase 2.6 • Parquet Snappy • FastAPI • Streamlit GIS

---

### SLIDE 2: Latar Belakang Krisis Karhutla & Justifikasi Big Data 4V
*Kategori Rubrik: KRITERIA 1 • DEFINISI MASALAH & JUSTIFIKASI BIG DATA (15%)*

**Urgensi Masalah & Kegagalan RDBMS**
- Kebakaran lahan gambut Sumatera & Kalimantan melepaskan radiasi panas (FRP) persisten & kabut asap lintas batas.
- Sistem RDBMS konvensional mengalami jeda agregasi 4–12 jam serta pasif (tanpa rekomendasi alokasi armada).
- Bottleneck RDBMS: Write-lock contention saat ingestion ratusan event/s, degradasi indeks B-Tree pada jutaan baris, dan boros disk 4–5x dibanding kolumnar.

**Pemenuhan Karakteristik Big Data 4V**
- Volume: 100.000 observasi aktual VIIRS 375m (11,08 MB CSV; 18 atribut) hingga proyeksi 1.000.000 baris.
- Velocity: Aliran telemetri kontinu 50–500 pesan/detik (burst >1.000 msg/s), target latensi deteksi < 3 detik.
- Variety: Stream JSON 14 kolom + poligon 239 sel grid 1°×1° + 29 provinsi + luas kerentanan gambut (Ha).
- Veracity: Watermarking 10 menit, karantina data korup, & filter confidence='high' + FRP >= 20 MW.

---

### SLIDE 3: Arsitektur Solusi: End-to-End Hybrid Lambda Architecture
*Kategori Rubrik: KRITERIA 2 • ARSITEKTUR & METODOLOGI (25%)*

![Arsitektur Solusi: End-to-End Hybrid Lambda Architecture](shots/architecture_lambda.png)
*Alur Hulu-ke-Hilir: NASA VIIRS -> Apache Kafka (3 Partisi) -> Speed Layer (PySpark + HBase) & Batch Layer (Parquet Snappy) -> FastAPI (<5ms) -> Streamlit GIS & DSS BNPB.*

---

### SLIDE 4: Orkestrasi Kontainer Docker, WSL2 Runtime & Inisialisasi Skema
*Kategori Rubrik: IMPLEMENTASI TEKNIS 3A • INSTALASI & KONFIGURASI ENVIRONMENT*

![Stack Docker Aktif (Zookeeper, Kafka, HBase, Hive) & Runtime WSL2 (Java 17, PySpark 4.2, FastAPI, Streamlit)](shots/env_docker_containers.png)
*Stack Docker Aktif (Zookeeper, Kafka, HBase, Hive) & Runtime WSL2 (Java 17, PySpark 4.2, FastAPI, Streamlit)*

![Inisialisasi Topic Kafka 'hotspot-stream' (3 Partisi, Retensi 168 Jam) & Koneksi HBase Thrift (:9090)](shots/env_topic_hbase_setup.png)
*Inisialisasi Topic Kafka 'hotspot-stream' (3 Partisi, Retensi 168 Jam) & Koneksi HBase Thrift (:9090)*

---

### SLIDE 5: Apache HBase Master Web UI & Inovasi Reverse-Chronological RowKey
*Kategori Rubrik: IMPLEMENTASI TEKNIS 3A • VERIFIKASI STORAGE OPERASIONAL NOSQL*

- HBase Master UI (:16010) mengonfirmasi RegionServer aktif dan tabel operasional 'hotspot' berstatus ENABLED.
- Tiga Column Family terpisah sesuai akses: 'd' (telemetri sensor), 'g' (dimensi grid provinsi & gambut), 'a' (alert kritis).
- Desain Composite RowKey: grid_id#(99999999-YYYYMMDD)#acq_time#seq_id.
- Menjamin data terbaru selalu di urutan pertama secara leksikografis O(log N) dengan 0% collision.

![Apache HBase Master Web UI & Inovasi Reverse-Chronological RowKey](shots/ui_hbase_master.png)

---

### SLIDE 6: Struktur Repositori Modular & Clean Code Kafka Producer
*Kategori Rubrik: IMPLEMENTASI TEKNIS 3B • CLEAN CODE INGESTION LAYER*

- Arsitektur kode modular terbagi dalam 6 paket: ingestion/, streaming/, storage/, serving/, dashboard/, tests/.
- Kelas TelemetryProducer menerapkan kontrak JSON ketat 14 kolom pada metode statis _parse_row().
- Partisi deterministik menggunakan key=grid_id guna menjamin urutan waktu FIFO per sel wilayah 1°×1°.
- Dilengkapi adaptive rate limiter sub-milidetik & graceful SIGINT/SIGTERM queue flush.

![Struktur Repositori Modular & Clean Code Kafka Producer](shots/code_ingestion_clean.png)

---

### SLIDE 7: Clean Code PySpark Structured Streaming & Broadcast Spatial Join
*Kategori Rubrik: IMPLEMENTASI TEKNIS 3B • CLEAN CODE STREAMING ETL*

- Transformasi DataFrame murni pada parse_and_enrich_stream() memudahkan pengujian otomatis.
- Menerapkan withWatermark('event_timestamp', '10 minutes') untuk menangani keterlambatan transmisi satelit.
- In-Memory Broadcast Join (broadcast(ref_df)) menggabungkan 239 sel grid tanpa network shuffle.
- Deteksi anomali otomatis mengklasifikasikan level EXTREME, HIGH (conf='high' & FRP>=20 MW), WARNING, NORMAL.

![Clean Code PySpark Structured Streaming & Broadcast Spatial Join](shots/code_etl_streaming_clean.png)

---

### SLIDE 8: Clean Code Parquet Data Lake & Matriks Energi Lahan Gambut
*Kategori Rubrik: IMPLEMENTASI TEKNIS 3B • CLEAN CODE BATCH ETL & ANALISIS*

- Pipeline batch memanfaatkan vektorisasi kolumnar PyArrow & kompresi Snappy terpartisi acq_date.
- Menghitung agregasi provinsi (hotspot_count, total_frp, avg_frp, max_frp) atas 100.000 rekaman.
- Mengalkulasi Peatland Thermal Energy Accumulation Matrix dalam satuan Gigajoule (1 MW = 3,6 GJ/jam).
- Menghitung peatland_hazard_score multi-kriteria (40% Densitas + 35% FRP Puncak + 25% Luas Gambut).

![Clean Code Parquet Data Lake & Matriks Energi Lahan Gambut](shots/code_analytics_clean.png)

---

### SLIDE 9: Demo Live Speed Layer: Kafka Ingestion -> PySpark -> HBase Sink
*Kategori Rubrik: IMPLEMENTASI TEKNIS 3C • DEMO APLIKASI BERJALAN TANPA ERROR*

![Kafka Producer Live: 1.000 event terkirim dalam 2,00s (499,44 msg/s, 0 error) terbagi ke 3 partisi](shots/demo_kafka_ingestion.png)
*Kafka Producer Live: 1.000 event terkirim dalam 2,00s (499,44 msg/s, 0 error) terbagi ke 3 partisi*

![PySpark Streaming Live: Broadcast join 239 grid & tulis mikro-batch ke HBase (1.361,9 rekaman/detik)](shots/demo_spark_streaming.png)
*PySpark Streaming Live: Broadcast join 239 grid & tulis mikro-batch ke HBase (1.361,9 rekaman/detik)*

---

### SLIDE 10: Demo Live HBase Scan & Efisiensi Parquet Data Lake (Hemat 77,48%)
*Kategori Rubrik: IMPLEMENTASI TEKNIS 3C • DEMO DUAL STORAGE & BATCH ANALYTICS*

![HBase Thrift Range Scan: Validasi pembacaan cepat Reverse-Chronological RowKey & pengayaan provinsi](shots/demo_hbase_scan.png)
*HBase Thrift Range Scan: Validasi pembacaan cepat Reverse-Chronological RowKey & pengayaan provinsi*

![Parquet Snappy Build (100k baris): CSV 11,08 MB -> Parquet 2,50 MB (Reduksi 77,48%, proses 1,48 detik)](shots/demo_parquet_lake.png)
*Parquet Snappy Build (100k baris): CSV 11,08 MB -> Parquet 2,50 MB (Reduksi 77,48%, proses 1,48 detik)*

---

### SLIDE 11: Demo Live Batch Analytics & FastAPI Swagger UI (SLA < 5 ms)
*Kategori Rubrik: IMPLEMENTASI TEKNIS 3C • DEMO BATCH ENGINE & SERVING REST API*

![Batch Analytics (0,96s): 29 Provinsi & 239 Grid dievaluasi; Kalimantan Tengah tertinggi (406.005,8 MW)](shots/demo_batch_analytics.png)
*Batch Analytics (0,96s): 29 Provinsi & 239 Grid dievaluasi; Kalimantan Tengah tertinggi (406.005,8 MW)*

![FastAPI Live (/docs): Eksekusi GET /api/v1/prescriptive/action-plan mengembalikan HTTP 200 JSON (<5 ms)](shots/ui_fastapi_swagger.png)
*FastAPI Live (/docs): Eksekusi GET /api/v1/prescriptive/action-plan mengembalikan HTTP 200 JSON (<5 ms)*

---

### SLIDE 12: Streamlit GIS Command Center: Early Warning & Peta Multi-Layer
*Kategori Rubrik: VISUALISASI & WAWASAN (10%) • PETA SPATIO-TEMPORAL INTERAKTIF*

- Early Warning Banner aktif mendeteksi 698 titik api BAHAYA EKSTREM (puncak 157,4 MW di Grid g087114 Kalteng).
- 4 Kartu KPI Eksekutif merangkum 18.929 titik api aktif dan radiasi kumulatif 267.148,8 MW.
- Peta interaktif Folium memadukan OpenStreetMap, Thermal Heatmap, Marker Cluster 375m (klaster 632 & 432 titik di Kalimantan), serta 239 Grid Risiko.

![Streamlit GIS Command Center: Early Warning & Peta Multi-Layer](shots/ui_streamlit_gis_map.png)

---

### SLIDE 13: Wawasan Spasial-Temporal: Ranking Provinsi & Tren Harian FRP
*Kategori Rubrik: VISUALISASI & WAWASAN (10%) • ANALITIK HISTORIS LINTAS DIMENSI*

- Visualisasi interaktif Plotly mengungkap konsentrasi ekstrem karhutla pada provinsi berlahan gambut luas.
- Kalimantan Tengah mendominasi total FRP nasional, disusul Kalimantan Barat, Kalimantan Timur, Papua Selatan, Kalsel, dan Sumsel.
- Grafik sumbu ganda memetakan korelasi fluktuasi jumlah titik api harian terhadap lonjakan energi radiasi MW.

![Wawasan Spasial-Temporal: Ranking Provinsi & Tren Harian FRP](shots/ui_streamlit_analytics.png)

---

### SLIDE 14: Modul Analisis Preskriptif: Alokasi Armada BNPB & Manggala Agni
*Kategori Rubrik: VISUALISASI & WAWASAN (10%) • KEPUTUSAN PRESKRIPTIF (GRADE A)*

- Mentransformasi data telemetri menjadi rekomendasi pengerahan sumber daya taktis berbasis Indeks Prioritas.
- Grid g086113 (Skor 0,823), g087112 (0,780), dan g087114 (0,713) di Kalteng berstatus DARURAT TINGKAT 1 (MERAH).
- Rekomendasi otomatis per zona merah: 3 Helikopter Water Bombing BNPB, 6 Regu Manggala Agni, & 60.000 L air.
- Dilengkapi fitur ekspor Rencana Operasi (.CSV) siap pakai bagi pusat komando lapangan.

![Modul Analisis Preskriptif: Alokasi Armada BNPB & Manggala Agni](shots/ui_streamlit_prescriptive.png)

---

### SLIDE 15: Hasil Uji Otomatis (52/52 Lulus), Kesimpulan & Tautan Video
*Kategori Rubrik: VERIFIKASI MUTU, KESIMPULAN & VIDEO PEMAPARAN*

- 52/52 skenario pytest (Unit, Boundary, E2E Integration, Latency <3s, & 120s Memory Soak Audit) LULUS 100%.
- Solusi Lambda Big Data terbukti mengatasi limitasi RDBMS: hemat disk 77,48%, HBase write 1.361,9 rec/s, API <5 ms.
- Memberikan dampak nyata peringatan dini & optimasi pengerahan armada karhutla nasional.
- Tautan Video Pemaparan YouTube: [Sematkan URL YouTube Kelompok 6 di Sini Sebelum Upload EMAS]

![Hasil Uji Otomatis (52/52 Lulus), Kesimpulan & Tautan Video](shots/demo_test_suite.png)

---
