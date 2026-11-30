# Pengujian Otomatis & Benchmarking — Pytest Suite (`tests/`)

## Fungsi & Peran
Memastikan keandalan sistem, kepatuhan kontrak skema data antar lapisan, ketahanan terhadap data korup, kepatuhan SLA latensi (< 150 ms API, < 3s E2E), skalabilitas hingga 1.000.000 baris, dan bebas kebocoran memori melalui **52 skenario pengujian otomatis**.

- **Tier 1 & 2 (`test_kafka_ingestion.py`, `test_spark_filter.py`, `test_hbase_storage.py`, `test_serving_api.py`):** Unit test cakupan fitur & uji kasus batas (*boundary/corner cases*).
- **Tier 3 (`test_e2e_pipeline.py`):** Uji integrasi lintas lapisan dari Kafka -> Spark -> HBase/Parquet -> FastAPI -> DSS.
- **Tier 4 (`benchmark_latency.py`, `benchmark_scalability.py`, `test_stability.py`):** Benchmark latensi end-to-end, skalabilitas 10k/100k/1M baris, dan audit kestabilan memori (*120s soak test*).

## Daftar Command
```bash
# 1. Jalankan seluruh uji fungsional & integrasi cepat (Tier 1-3: 45 skenario, ~7 detik)
pytest -v -m "not tier4"

# 2. Jalankan SELURUH 52 skenario (termasuk benchmark & 120s soak test)
pytest -v

# 3. Jalankan pengujian untuk modul spesifik
pytest tests/test_kafka_ingestion.py -v
pytest tests/test_spark_filter.py -v
pytest tests/test_hbase_storage.py -v
pytest tests/test_serving_api.py -v
pytest tests/test_e2e_pipeline.py -v

# 4. Jalankan benchmark latensi & skalabilitas secara terpisah
python3 tests/benchmark_latency.py
python3 tests/benchmark_scalability.py
```

## Membuat Instance / Environment Pengujian Baru (Terisolasi)
Jika ingin menjalankan pengujian pada *environment* atau *cache* yang benar-benar bersih tanpa mencemari cache sebelumnya:

```bash
# 1. Menjalankan pytest dengan direktori cache baru & tanpa plugin cache lama
pytest -o cache_dir=/tmp/pytest_cache_fresh -v -m "not tier4"

# 2. Menjalankan suite di dalam virtual environment baru yang bersih
python3 -m venv /tmp/venv_test
source /tmp/venv_test/bin/activate
pip install -r requirements.txt
pytest -v -m "not tier4"
```
