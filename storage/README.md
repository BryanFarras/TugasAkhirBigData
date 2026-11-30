# Layer Storage & Batch Analytics — Apache HBase, Parquet & Hive (`storage/`)

## Fungsi & Peran
Lapisan penyimpanan menerapkan strategi **Dual Storage** pada Arsitektur Lambda:

1. **Apache HBase (`hbase_sink.py` & `schema/hbase_schema.txt`) — Operational NoSQL Store**:
   - Menyimpan hasil deteksi real-time dari PySpark ke tabel `hotspot` melalui Thrift RPC (`localhost:9090`).
   - Menggunakan **Reverse-Chronological Composite RowKey**: `{grid_id}#{99999999 - YYYYMMDD}#{acq_time}#{seq_id}` agar titik api terbaru selalu berada di posisi teratas secara leksikografis.
   - Terbagi ke dalam 3 *Column Families*: `d` (telemetri sensor), `g` (dimensi grid provinsi & gambut), dan `a` (status alert kritis).
2. **Apache Parquet Data Lake (`build_parquet_lake.py`) — Analytical Columnar Lake**:
   - Mengonversi 100.000 baris CSV mentah (11,08 MB) menjadi format kolumnar Parquet terkompresi **Snappy** (2,50 MB — hemat disk **77,48%**) yang dipartisi berdasarkan `acq_date`.
3. **Batch Analytics Engine (`batch_analytics.py`) — Materialized Batch Views**:
   - Menghitung peringkat akumulasi FRP per provinsi, *Peatland Thermal Energy Accumulation Matrix* (Gigajoule), tren harian/diurnal, serta skor Indeks Bahaya Preskriptif ke `data/lake/batch_views/`.

## Daftar Command

### Apache HBase
```bash
# Cek koneksi HBase Thrift Server (port 9090)
python3 storage/hbase_sink.py --health-check

# Inisialisasi tabel 'hotspot' beserta column family (d, g, a)
python3 storage/hbase_sink.py --init-schema

# Tulis 1 data sampel & verifikasi baca kembali
python3 storage/hbase_sink.py --sample-write

# Scan 10 rekaman terbaru
python3 storage/hbase_sink.py --scan --limit 10

# Prefix scan pada grid wilayah tertentu
python3 storage/hbase_sink.py --scan --prefix g087114# --limit 10

# Reset / buat ulang tabel 'hotspot'
python3 storage/hbase_sink.py --recreate-table
```

### Parquet Data Lake & Batch Analytics
```bash
# Bangun Parquet Data Lake terpartisi Snappy + verifikasi latensi
python3 storage/build_parquet_lake.py

# Verifikasi Parquet Lake yang sudah terbentuk tanpa rebuild
python3 storage/build_parquet_lake.py --verify-only

# Jalankan Batch Analytics (menghasilkan 7 berkas Parquet & JSON views)
python3 storage/batch_analytics.py
```

## Membuat Instance Baru (Jika Diperlukan Fresh / Terpisah)

### 1. Membuat Instance Kontainer Apache HBase Baru
```bash
# Via Docker Compose (hapus container lama lalu buat baru)
docker compose rm -sf hbase
docker compose up -d hbase

# Atau via Docker CLI standalone (ganti port 9091/16011 jika ingin instance kedua paralel)
docker run -d --name hbase-new \
  -p 9090:9090 -p 16010:16010 \
  -e HBASE_MANAGES_ZK=true \
  harisekhon/hbase:2.6

# Inisialisasi ulang skema tabel pada instance baru
python3 storage/hbase_sink.py --init-schema
```

### 2. Membuat Instance Kontainer Apache Hive Baru
```bash
# Via Docker Compose
docker compose rm -sf hive
docker compose up -d hive

# Atau via Docker CLI standalone (dengan mount folder ./data ke /data)
docker run -d --name hive-new \
  -p 10000:10000 -p 10002:10002 \
  -e SERVICE_NAME=hiveserver2 \
  -v "$(pwd)/data:/data" \
  apache/hive:4.2.1
```

### 3. Membuat Direktori Parquet Data Lake & Batch Views Baru
```bash
# Membangun instance Parquet Lake & Batch Views di folder terpisah
python3 storage/build_parquet_lake.py --output data/lake/hotspots_parquet_v2
python3 storage/batch_analytics.py --lake data/lake/hotspots_parquet_v2 --views data/lake/batch_views_v2
```
