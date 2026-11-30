# Layer Ingestion — Apache Kafka (`ingestion/`)

## Fungsi & Peran
Lapisan *Data Ingestion* bertugas menyerap aliran telemetri titik api satelit NASA FIRMS VIIRS secara paralel dan tahan gangguan (*zero data loss*), memisahkan kecepatan produksi data dari kecepatan pemrosesan *consumer* di PySpark.

- **`create_topic.sh`**: Menginisialisasi topic `hotspot-stream` dengan **3 partisi paralel**, `replication-factor 1`, dan kebijakan retensi **168 jam (7 hari)**.
- **`kafka_producer.py`**: Membaca `data/viirs_hotspot_100k.csv`, memvalidasi skema JSON 14 kolom, melakukan partisi deterministik berdasarkan kunci spasial `grid_id` (agar urutan kronologis per sel wilayah terjaga), dan mengukur *throughput* pengiriman secara real-time.
- **`verify_kafka.sh`**: Skrip verifikasi otomatis 5 tahap (deteksi kontainer, metadata topic, uji kirim 500 pesan, konsumsi, dan keseimbangan partisi).

## Daftar Command
```bash
# 1. Buat & konfigurasi topic 'hotspot-stream'
bash ingestion/create_topic.sh

# 2. Kirim 1.000 event dengan laju 500 pesan/detik
python3 ingestion/kafka_producer.py --max-messages 1000 --rate 500

# 3. Jalankan feed kontinu (looping dataset pada 100 msg/detik)
python3 ingestion/kafka_producer.py --rate 100 --loop

# 4. Mode burst tanpa batas kecepatan (--rate 0)
python3 ingestion/kafka_producer.py --max-messages 5000 --rate 0

# 5. Verifikasi subsistem Kafka secara otomatis
bash ingestion/verify_kafka.sh
```
