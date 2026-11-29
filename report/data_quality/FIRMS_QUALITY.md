# Laporan Kualitas Data: Arsip NASA FIRMS VIIRS Indonesia

Dibuat otomatis oleh `storage/quality_report.py` dari hasil job `storage/normalize_firms.py`.
Sumber dan checksum tiap file ada di `data/firms_manifest.csv`.

## Gerbang

| Pemeriksaan | Hasil | Angka |
|---|---|---|
| Baris tiap file di Spark sama dengan manifes | LULUS | 22 file, 4,822,123 baris |
| Mentah = ditolak + valid | LULUS | 4,822,123 = 0 + 4,822,123 |
| Tersimpan = valid dikurangi duplikat | LULUS | 4,822,123 tersimpan, 4,822,123 deteksi unik, 0 duplikat |
| hotspot_id unik | LULUS | 4,822,123 id untuk 4,822,123 baris |

## Cakupan

- 4,822,123 deteksi, 2012-01-20 sampai 2025-12-31, 5,094 tanggal berbeda.
- 4,554,085 deteksi kebakaran vegetasi pada 371 sel grid 1 derajat.
- 47,507 di antaranya darurat (confidence high dan FRP >= 20 MW).

## Baris per tahun dan satelit

| Tahun | S-NPP | NOAA-20 | Total |
|---|---|---|---|
| 2012 | 318,613 | 0 | 318,613 |
| 2013 | 257,222 | 0 | 257,222 |
| 2014 | 555,597 | 0 | 555,597 |
| 2015 | 875,824 | 0 | 875,824 |
| 2016 | 117,250 | 0 | 117,250 |
| 2017 | 90,849 | 0 | 90,849 |
| 2018 | 191,173 | 181,069 | 372,242 |
| 2019 | 437,281 | 437,645 | 874,926 |
| 2020 | 91,536 | 93,213 | 184,749 |
| 2021 | 68,325 | 71,063 | 139,388 |
| 2022 | 57,220 | 63,803 | 121,023 |
| 2023 | 253,388 | 250,312 | 503,700 |
| 2024 | 104,186 | 116,040 | 220,226 |
| 2025 | 96,056 | 94,458 | 190,514 |

## Jenis sumber panas (kolom `type`)

Hanya jenis 0 yang dipakai untuk analisis kebakaran.

| type | Arti | Baris |
|---|---|---|
| 0 | kebakaran vegetasi (diduga) | 4,554,085 |
| 1 | gunung api aktif | 71,822 |
| 2 | sumber panas statis di darat | 170,874 |
| 3 | lepas pantai | 25,342 |

## Confidence dan FRP (kebakaran vegetasi)

| Confidence | Baris |
|---|---|
| high | 149,817 |
| low | 297,943 |
| nominal | 4,106,325 |

| min | p25 | median | p75 | p95 | p99 | maks | rata-rata |
|---|---|---|---|---|---|---|---|
| 0.0 | 2.51 | 4.73 | 8.6 | 26.18 | 64.78 | 1951.3 | 8.3 |

## Tabel referensi grid

- 684,701 deteksi vegetasi (15.0%) berada di 143 sel yang tidak ada di `ref_grid_provinsi.csv`.

Sepuluh sel tak terpetakan dengan deteksi terbanyak:

| grid_id | Deteksi | Total FRP (MW) |
|---|---|---|
| g091101 | 107,281 | 1,018,304.7 |
| g091100 | 62,148 | 514,199.6 |
| g090102 | 48,825 | 364,192.3 |
| g089101 | 43,489 | 365,734.3 |
| g091109 | 38,748 | 383,087.7 |
| g090103 | 30,750 | 180,197.6 |
| g091102 | 29,706 | 248,868.5 |
| g090101 | 28,424 | 177,412.2 |
| g091099 | 17,638 | 153,658.5 |
| g087101 | 17,483 | 144,016.8 |
