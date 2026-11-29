# Laporan Batch Layer

Dibuat oleh `tests/batch_gate.py`.

## Gerbang

| Pemeriksaan | Hasil | Angka |
|---|---|---|
| silver = gabungan unik arsip dan streaming | LULUS | 4,822,123 baris dari arsip 4,822,123 dan streaming 3,200 |
| Hive mengenali semua partisi tanggal | LULUS | 5,094 dari 5,094 |
| Hive = Spark SQL: per_provinsi | LULUS | 39 baris |
| Hive = Spark SQL: tren_tahunan_snpp | LULUS | 14 baris |
| Hive = Spark SQL: energi_provinsi_bergambut | LULUS | 16 baris |
| Hive = Spark SQL: satu_minggu | LULUS | 38 baris |
| Hive = Spark SQL: total_silver | LULUS | 1 baris |
| Hive = Spark SQL: total_gold | LULUS | 1 baris |
| ringkasan gold sama dengan hitungan dari silver | LULUS | ['4554085', '47507', '3.7804653E7'] |
| Hive hanya membaca partisi pada rentang filter | LULUS | 7 dari 5,094 partisi |
| Spark SQL memakai PartitionFilters | LULUS |  |
| HBase gold_province_daily lengkap | LULUS | 146,969 baris |
| HBase gold_grid_risk lengkap | LULUS | 371 baris |
| HBase gold_grid_priority lengkap | LULUS | 89 baris |

## Waktu job batch (detik)

| silver | gold | hbase |
|---|---|---|
| 112.2 | 52.9 | 14.4 |

## Waktu query (detik, sekali jalan)

Waktu Hive termasuk start klien beeline, jadi tidak sebanding langsung dengan Spark.
Query Hive tanpa filter tanggal lambat: satu file kecil per tanggal, dan Tez mode lokal
mengerjakan task bergantian. Jangan menaikkan `tez.am.inline.task.execution.max-tasks`:
saat dicoba (8 task), hasil hitungannya salah. Untuk demo Hive pakai filter tanggal atau
tabel gold.

| Query | Hive (Tez) | Spark SQL |
|---|---|---|
| per_provinsi | 235.75 | 15.22 |
| tren_tahunan_snpp | 228.53 | 10.49 |
| energi_provinsi_bergambut | 225.83 | 9.37 |
| satu_minggu | 5.22 | 0.39 |
| total_silver | 225.64 | 7.79 |
| total_gold | 4.48 | 0.16 |

## Partition pruning

- Hive `EXPLAIN DEPENDENCY`: 7 dari 5,094 partisi dibaca.
- Spark: `PartitionFilters: [isnotnull(acq_date#16), (acq_date#16 >= 2023-10-01), (acq_date#16 <= 2023-10-07)]`

## Tren tahunan kebakaran vegetasi (satelit S-NPP)

| Tahun | Deteksi | Rata-rata FRP (MW) |
|---|---|---|
| 2012 | 308551 | 9.061 |
| 2013 | 248917 | 9.936 |
| 2014 | 540491 | 8.728 |
| 2015 | 859411 | 8.165 |
| 2016 | 107803 | 8.711 |
| 2017 | 83051 | 7.365 |
| 2018 | 181236 | 8.212 |
| 2019 | 424533 | 8.294 |
| 2020 | 81518 | 7.483 |
| 2021 | 58784 | 6.987 |
| 2022 | 47333 | 7.244 |
| 2023 | 236123 | 7.812 |
| 2024 | 89940 | 7.908 |
| 2025 | 83270 | 8.342 |

## Provinsi yang punya lahan gambut

| Wilayah gambut | Luas gambut (ha) | Deteksi | Total FRP (MW) |
|---|---|---|---|
| Kalimantan Barat | 1680135.0 | 547641 | 6283683.5 |
| Kalimantan Tengah | 2659234.0 | 659724 | 5526598.8 |
| Sumatera Selatan | 1262385.0 | 483876 | 4370472.2 |
| Riau | 3867413.0 | 443856 | 3510823.8 |
| Papua (sebelum pemekaran) | 2644438.0 | 311669 | 2562688.7 |
| Kalimantan Timur (termasuk Kalimantan Utara) | 332265.0 | 270648 | 2222308.5 |
| Jambi | 621089.0 | 172652 | 1681198.6 |
| Kalimantan Selatan | 106271.0 | 178944 | 1307283.5 |
| Kepulauan Bangka Belitung | 42568.0 | 66693 | 621209.7 |
| Sumatera Utara | 261234.0 | 76460 | 581426.9 |
| Aceh | 215704.0 | 66614 | 520899.3 |
| Lampung | 49331.0 | 66258 | 453970.4 |
| Sumatera Barat | 100687.0 | 46704 | 417637.5 |
| Kepulauan Riau | 8186.0 | 22632 | 197108.4 |
| Bengkulu | 8052.0 | 24549 | 189138.0 |
| Papua Barat (sebelum pemekaran) | 1046483.0 | 12682 | 77999.0 |

## Prioritas grid, 7 hari sampai 2025-12-31

Heuristik kelompok, lihat `storage/gold.py`.

| Peringkat | Grid | Provinsi | Deteksi | Darurat | Skor | Tingkat |
|---|---|---|---|---|---|---|
| 1 | g088121 | Sulawesi Tengah | 32 | 0 | 0.75 | SIAGA |
| 2 | g083139 | Papua Selatan | 13 | 0 | 0.398 | SIAGA |
| 3 | g089122 | Sulawesi Tengah | 9 | 0 | 0.3022 | SIAGA |
| 4 | g083138 | Papua Selatan | 2 | 0 | 0.2976 | SIAGA |
| 5 | g090103 | Riau | 2 | 0 | 0.2929 | SIAGA |
| 6 | g090117 | Kalimantan Timur | 17 | 0 | 0.2926 | SIAGA |
| 7 | g084139 | Papua Selatan | 2 | 0 | 0.2819 | SIAGA |
| 8 | g090101 | Riau | 1 | 0 | 0.2654 | SIAGA |
| 9 | g088119 | Sulawesi Barat | 14 | 0 | 0.2622 | SIAGA |
| 10 | g088112 | Kalimantan Tengah | 4 | 0 | 0.2618 | SIAGA |
