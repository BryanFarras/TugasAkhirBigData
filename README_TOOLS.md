# Panduan Lengkap Tools, Peran Arsitektural & Daftar Command

Dokumen ini merangkum seluruh *tools* dan komponen teknologi yang digunakan pada proyek **Sistem Terpadu Pemantauan Spatio-Temporal Titik Api (*Hotspot*) & Peringatan Dini Karhutla Indonesia**, lengkap dengan **fungsi/perannya** dalam Arsitektur Lambda serta **command eksekusi** masing-masing di lingkungan **WSL2 (Ubuntu 22.04)**.

---

## Persiapan Umum Lingkungan (Wajib Sebelum Menjalankan Tool Apa Pun)

```bash
cd /mnt/c/Users/asus/Documents/BigData/FinalProject
source venv/bin/activate
```

---

## Daftar Isi Tools & Modul
1. [Docker Compose — Orkestrasi Infrastruktur](#1-docker-compose--orkestrasi-infrastruktur)
2. [Apache Kafka & Zookeeper — Data Ingestion Broker (`ingestion/`)](#2-apache-kafka--zookeeper--data-ingestion-broker-ingestion)
3. [PySpark Structured Streaming — Speed Layer (`streaming/`)](#3-pyspark-structured-streaming--speed-layer-streaming)
4. [Apache HBase — Operational NoSQL Storage (`storage/hbase_sink.py`)](#4-apache-hbase--operational-nosql-storage-storagehbase_sinkpy)
5. [Apache Parquet & Batch Analytics — Batch Layer (`storage/`)](#5-apache-parquet--batch-analytics--batch-layer-storage)
6. [Apache Hive — Metastore & SQL Warehouse (`docker-compose.yml`)](#6-apache-hive--metastore--sql-warehouse-docker-composeyml)
7. [FastAPI & Uvicorn — Serving Layer REST API (`serving/`)](#7-fastapi--uvicorn--serving-layer-rest-api-serving)
8. [Streamlit, Folium & Plotly — Visualisasi GIS & DSS (`dashboard/`)](#8-streamlit-folium--plotly--visualisasi-gis--dss-dashboard)
9. [Pytest & Benchmark Suite — Pengujian Otomatis (`tests/`)](#9-pytest--benchmark-suite--pengujian-otomatis-tests)

---

## 1. Docker Compose — Orkestrasi Infrastruktur

### Fungsi & Peran
- Mengelola dan menyalakan seluruh layanan infrastruktur terdistribusi dalam kontainer terisolasi pada jaringan `bigdata-net`:
  - `zookeeper` (port `2181`): Koordinator metadata cluster Kafka.
  - `kafka` (port `9092`, `29092`): Message broker streaming telemetri satelit.
  - `hbase` (port `9090` Thrift RPC, `16010` Master Web UI): Basis data NoSQL operasional.
  - `hive` (port `10000` JDBC, `10002` Web UI): SQL Data Warehouse & Metastore.

### Command Penting
```bash
# Menyalakan seluruh layanan di background
docker compose up -d

# Memeriksa status dan port masing-masing kontainer
docker compose ps

# Melihat log kontainer tertentu (misal kafka atau hbase)
docker logs kafka --tail 50
docker logs hbase --tail 50

# Menghentikan seluruh layanan (tanpa menghapus image)
docker compose down

# Membuat ulang seluruh instance kontainer dari nol (fresh recreate)
docker compose down && docker compose up -d --force-recreate

# Membuat network Docker terisolasi secara manual jika menjalankan container standalone
docker network create bigdata-net
```

---

## 2. Apache Kafka & Zookeeper — Data Ingestion Broker (`ingestion/`)

> Panduan folder: [ingestion/README.md](ingestion/README.md)

### Fungsi & Peran
- **Peran Arsitektural:** Lapisan *Data Ingestion* berkecepatan tinggi (*Velocity*) untuk menampung aliran data telemetri satelit NASA FIRMS VIIRS sebelum diproses oleh Spark, sehingga tidak terjadi kehilangan data (*zero data loss*) saat lonjakan trafik atau restart consumer.
- **Komponen:**
  - `ingestion/create_topic.sh`: Membuat topic `hotspot-stream` dengan **3 partisi paralel** dan retensi **168 jam (7 hari)**.
  - `ingestion/kafka_producer.py`: Simulator satelit yang membaca `data/viirs_hotspot_100k.csv`, melakukan serialisasi JSON 14 kolom, dan mengirim pesan berpartisi deterministik berdasarkan `grid_id`.
  - `ingestion/verify_kafka.sh`: Skrip uji otomatis untuk memverifikasi koneksi broker, partisi topic, producer, dan consumer.

### Command Penting
```bash
# 1. Membuat dan mengonfigurasi topic 'hotspot-stream' (3 partisi)
bash ingestion/create_topic.sh

# 2. Mengirimkan 1.000 event dengan laju 500 pesan/detik
python3 ingestion/kafka_producer.py --max-messages 1000 --rate 500

# 3. Mode stream kontinu (looping dataset pada 100 msg/detik)
python3 ingestion/kafka_producer.py --rate 100 --loop

# 4. Mode burst kecepatan penuh tanpa pembatas laju (0 = max speed)
python3 ingestion/kafka_producer.py --max-messages 5000 --rate 0

# 5. Verifikasi otomatis subsistem Kafka
bash ingestion/verify_kafka.sh

# 6. Melihat daftar topic & konsumsi sampel pesan langsung via Docker CLI
docker exec kafka /usr/bin/kafka-topics --bootstrap-server localhost:9092 --list
docker exec kafka /usr/bin/kafka-console-consumer --bootstrap-server localhost:9092 --topic hotspot-stream --from-beginning --max-messages 5
```

---

## 3. PySpark Structured Streaming — Speed Layer (`streaming/`)

> Panduan folder: [streaming/README.md](streaming/README.md)

### Fungsi & Peran
- **Peran Arsitektural:** Mesin komputasi *Speed Layer* real-time untuk mendeteksi anomali titik api kritis dalam hitungan detik (< 3 detik).
- **Komponen:**
  - `streaming/spark_streaming.py`: Mengonsumsi stream JSON dari topic `hotspot-stream`, menerapkan **10-minute watermarking**, melakukan klasifikasi tingkat bahaya (`EXTREME`, `HIGH`, `WARNING`, `NORMAL`), menyusun *Reverse-Chronological Composite RowKey*, dan menulis mikro-batch ke HBase via `foreachBatch`.
  - `streaming/broadcast_lookup.py`: Memuat `data/ref_grid_provinsi.csv` (239 sel grid) ke memori executor menggunakan **In-Memory Broadcast Join** agar pengayaan atribut provinsi dan lahan gambut berjalan tanpa *network shuffle*.

### Command Penting
```bash
# 1. Menjalankan streaming memproses seluruh backlog Kafka lalu berhenti bersih (cocok untuk demo/batch-micro)
python3 streaming/spark_streaming.py --available-now --console-output

# 2. Menjalankan streaming kontinu secara real-time ke HBase + tampilan konsol
python3 streaming/spark_streaming.py --console-output

# 3. Menjalankan streaming dengan batas waktu tertentu (misal 60 detik) dan mulai dari offset terbaru
python3 streaming/spark_streaming.py --starting-offsets latest --timeout 60

# 4. Menentukan direktori checkpoint khusus
python3 streaming/spark_streaming.py --available-now --checkpoint-dir /tmp/karhutla_chk
```

---

## 4. Apache HBase — Operational NoSQL Storage (`storage/hbase_sink.py`)

> Panduan folder: [storage/README.md](storage/README.md)

### Fungsi & Peran
- **Peran Arsitektural:** Penyimpanan operasional NoSQL berbasis *LSM-Tree* untuk tulis acak throughput tinggi (terukur **1.361,9 rekaman/detik**) dan pembacaan cepat titik api terbaru (*sub-second lookup*).
- **Desain Skema (`storage/schema/hbase_schema.txt`):**
  - Tabel: `hotspot`
  - **RowKey:** `{grid_id}#{99999999 - YYYYMMDD}#{acq_time}#{seq_id}` (urutan waktu terbalik otomatis).
  - **Column Families:** `d` (telemetri deteksi), `g` (dimensi grid provinsi & gambut), `a` (status alert kritis).
- **Web UI Monitoring:** `http://localhost:16010/master-status`

### Command Penting
```bash
# 1. Memeriksa koneksi kesehatan HBase Thrift Server (port 9090)
python3 storage/hbase_sink.py --health-check

# 2. Menginisialisasi skema tabel 'hotspot' (Column Families: d, g, a)
python3 storage/hbase_sink.py --init-schema

# 3. Menulis 1 sampel data uji dan langsung membacanya kembali
python3 storage/hbase_sink.py --sample-write

# 4. Memindai (range scan) 10 rekaman terbaru dari tabel 'hotspot'
python3 storage/hbase_sink.py --scan --limit 10

# 5. Memindai rekaman khusus satu sel grid (prefix scan)
python3 storage/hbase_sink.py --scan --prefix g087114# --limit 10

# 6. Menghapus & membuat ulang tabel 'hotspot' dari awal (reset data operasional)
python3 storage/hbase_sink.py --recreate-table

# 7. Menjalankan DDL schema langsung via HBase Shell di Docker
cat storage/schema/hbase_schema.txt | docker exec -i hbase hbase shell -n
```

---

## 5. Apache Parquet & Batch Analytics — Batch Layer (`storage/`)

> Panduan folder: [storage/README.md](storage/README.md)

### Fungsi & Peran
- **Peran Arsitektural:** Lapisan penyimpanan analitik kolumnar (*Batch Layer*) untuk pemrosesan data historis berskala besar (100.000 s.d. 1.000.000 baris).
- **Komponen:**
  - `storage/build_parquet_lake.py`: Mengonversi CSV mentah (11,08 MB) menjadi format kolumnar **Parquet terkompresi Snappy** (2,50 MB — hemat ruang **77,48%**) yang dipartisi berdasarkan `acq_date` di `data/lake/hotspots_parquet/`.
  - `storage/batch_analytics.py`: Menghitung agregasi total & puncak FRP per provinsi, *Peatland Thermal Energy Accumulation Matrix* (Gigajoule), tren harian, dan **Indeks Bahaya Preskriptif** lalu menyimpannya ke `data/lake/batch_views/`.

### Command Penting
```bash
# 1. Membangun Parquet Data Lake terpartisi + kompresi Snappy + verifikasi latensi
python3 storage/build_parquet_lake.py

# 2. Hanya memverifikasi integritas dan kecepatan query Parquet Lake yang sudah ada
python3 storage/build_parquet_lake.py --verify-only

# 3. Membangun Parquet Lake dengan jumlah baris terbatas (misal uji 10.000 baris)
python3 storage/build_parquet_lake.py --max-rows 10000

# 4. Menjalankan mesin Batch Analytics (menghasilkan 7 berkas materialized views)
python3 storage/batch_analytics.py
```

---

## 6. Apache Hive — Metastore & SQL Warehouse (`docker-compose.yml`)

### Fungsi & Peran
- **Peran Arsitektural:** Menyediakan antarmuka kueri SQL batch (`HiveServer2` pada port `10000`) dan katalog skema tabel di atas berkas Parquet pada folder `/data` yang terpasang (*mounted*) ke kontainer `hive`.
- **Web UI Monitoring:** `http://localhost:10002`

### Command Penting
```bash
# Masuk ke antarmuka Beeline CLI di dalam kontainer Hive
docker exec -it hive beeline -u jdbc:hive2://localhost:10000

# Menjalankan kueri SQL satu baris dari luar kontainer
docker exec -it hive beeline -u jdbc:hive2://localhost:10000 -e "SHOW DATABASES;"
```

---

## 7. FastAPI & Uvicorn — Serving Layer REST API (`serving/`)

> Panduan folder: [serving/README.md](serving/README.md)

### Fungsi & Peran
- **Peran Arsitektural:** Lapisan *Serving* asinkron non-blocking berlatensi **< 5 ms** (SLA < 150 ms) yang menjembatani penyimpanan HBase & Parquet Lake dengan aplikasi web maupun klien eksternal.
- **Endpoint Tersedia (`serving/main.py`):**
  - `GET /api/v1/health` — Status kesehatan HBase, Kafka, & Parquet Lake.
  - `GET /api/v1/hotspots/recent` — 50 titik api terkini.
  - `GET /api/v1/alerts/critical` — Daftar anomali kritis (`high` & `FRP >= 20 MW`).
  - `GET /api/v1/analytics/provinces` — Peringkat akumulasi FRP & hotspot per provinsi.
  - `GET /api/v1/analytics/trends` — Tren deret waktu harian.
  - `GET /api/v1/prescriptive/action-plan` — Rekomendasi penugasan armada helikopter BNPB & regu darat Manggala Agni.
- **Swagger UI Interaktif:** `http://localhost:8000/docs`

### Command Penting
```bash
# Menjalankan server REST API FastAPI di port 8000 (mode production/demo)
uvicorn serving.main:app --host 0.0.0.0 --port 8000

# Menjalankan server dengan auto-reload (mode development)
uvicorn serving.main:app --host 0.0.0.0 --port 8000 --reload

# Menguji endpoint langsung dari terminal menggunakan curl
curl http://localhost:8000/api/v1/health
curl "http://localhost:8000/api/v1/prescriptive/action-plan?top_n=5"
```

---

## 8. Streamlit, Folium & Plotly — Visualisasi GIS & DSS (`dashboard/`)

> Panduan folder: [dashboard/README.md](dashboard/README.md)

### Fungsi & Peran
- **Peran Arsitektural:** Lapisan *Visualization & Prescriptive Decision Support System (DSS)* yang menyajikan peta spatio-temporal interaktif (Heatmap, Marker Cluster resolusi 375m, Choropleth Grid 239 sel), *Early Warning Banner*, grafik analitik Plotly, serta tabel rencana operasi mitigasi karhutla BNPB & Manggala Agni dengan fitur ekspor CSV.
- **Akses Web UI:** `http://localhost:8501`

### Command Penting
```bash
# Menjalankan Streamlit GIS Dashboard di port 8501 (mode headless untuk WSL2)
streamlit run dashboard/app.py --server.address 0.0.0.0 --server.port 8501 --server.headless true

# Memeriksa validitas sintaks kode dashboard tanpa menyalakan server
python3 -m py_compile dashboard/app.py
```

---

## 9. Pytest & Benchmark Suite — Pengujian Otomatis (`tests/`)

> Panduan folder: [tests/README.md](tests/README.md)

### Fungsi & Peran
- **Peran Arsitektural:** Memastikan kualitas kode (*clean code*), integritas kontrak data antar lapisan, ketahanan terhadap data korup, latensi sub-3 detik, skalabilitas hingga 1 juta baris, dan bebas kebocoran memori (*120s soak test*) melalui **52 skenario pengujian terstruktur**.

### Command Penting
```bash
# 1. Menjalankan pengujian cepat (Tier 1, 2, 3 = 45 skenario, ~7 detik)
pytest -v -m "not tier4"

# 2. Menjalankan SELURUH 52 skenario pengujian termasuk benchmark & 120s soak test
pytest -v

# 3. Menjalankan pengujian per modul tertentu
pytest tests/test_kafka_ingestion.py -v
pytest tests/test_spark_filter.py -v
pytest tests/test_hbase_storage.py -v
pytest tests/test_serving_api.py -v
pytest tests/test_e2e_pipeline.py -v

# 4. Menjalankan skrip benchmark latensi & skalabilitas secara langsung
python3 tests/benchmark_latency.py
python3 tests/benchmark_scalability.py
```
