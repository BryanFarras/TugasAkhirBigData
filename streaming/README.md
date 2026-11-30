# Layer Streaming (Speed Layer) — PySpark Structured Streaming (`streaming/`)

## Fungsi & Peran
Lapisan *Speed Layer* memproses aliran telemetri dari Kafka secara real-time berlatensi rendah (< 3 detik) untuk mendeteksi anomali titik api kritis seketika saat data masuk.

- **`spark_streaming.py`**:
  - Membaca stream JSON dari topic Kafka `hotspot-stream`.
  - Menerapkan *10-minute event-time watermarking* untuk menoleransi keterlambatan transmisi satelit.
  - Mengklasifikasikan tingkat bahaya: `EXTREME` (`FRP >= 50`), `HIGH` (`confidence == 'high'` & `FRP >= 20`), `WARNING` (`FRP >= 10`), dan `NORMAL`.
  - Menyusun *Reverse-Chronological Composite RowKey* lalu menulis mikro-batch ke Apache HBase via `foreachBatch`.
- **`broadcast_lookup.py`**: Memuat tabel dimensi 239 sel grid (`data/ref_grid_provinsi.csv`) ke memori executor Spark menggunakan **In-Memory Broadcast Join** sehingga pengayaan nama provinsi, pulau, tingkat kerawanan, dan luas gambut berjalan tanpa *network shuffle*.

## Daftar Command
```bash
# 1. Proses seluruh data yang tersedia di Kafka ke HBase + tampilkan di konsol lalu berhenti bersih
python3 streaming/spark_streaming.py --available-now --console-output

# 2. Jalankan streaming kontinu secara real-time
python3 streaming/spark_streaming.py --console-output

# 3. Jalankan streaming dari offset terbaru dengan batas waktu 60 detik
python3 streaming/spark_streaming.py --starting-offsets latest --timeout 60

# 4. Gunakan lokasi checkpoint khusus
python3 streaming/spark_streaming.py --available-now --checkpoint-dir /tmp/karhutla_chk
```

## Membuat Instance Baru (Jika Diperlukan Fresh / Terpisah)
Jika ingin menyiapkan lingkungan eksekusi PySpark baru dari awal atau menjalankan *instance* job streaming paralel yang terisolasi:

### 1. Membuat Environment Python & Java Baru (WSL2)
```bash
# Instalasi OpenJDK 17 (wajib untuk PySpark 4.2.0)
sudo apt-get update && sudo apt-get install -y openjdk-17-jdk python3-venv

# Membuat virtual environment baru & instalasi dependensi
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Menjalankan Instance Streaming Job Baru (Checkpoint & Topic Terpisah)
```bash
# Membersihkan checkpoint lama atau menunjuk direktori checkpoint baru agar state mulai dari awal
rm -rf /tmp/karhutla_chk_new
python3 streaming/spark_streaming.py \
  --topic hotspot-stream \
  --checkpoint-dir /tmp/karhutla_chk_new \
  --hbase-table hotspot \
  --console-output
```
