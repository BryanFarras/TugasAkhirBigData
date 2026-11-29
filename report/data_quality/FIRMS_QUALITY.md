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
| Titik tanpa provinsi di bawah 0.5% | LULUS | 114 deteksi vegetasi (0.003%) |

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

## Per provinsi (kebakaran vegetasi, 2012-2025)

Provinsi ditentukan lewat tabel grid 0,1 derajat `data/ref_province_cells.csv`.

| Provinsi | Deteksi | Darurat | Total FRP (MW) |
|---|---|---|---|
| Kalimantan Tengah | 659,724 | 7,051 | 5,526,598.8 |
| Kalimantan Barat | 547,641 | 7,146 | 6,283,683.5 |
| Sumatera Selatan | 483,876 | 9,008 | 4,370,472.2 |
| Riau | 443,856 | 5,471 | 3,510,823.8 |
| Nusa Tenggara Timur | 359,947 | 2,302 | 2,377,881.2 |
| Papua Selatan | 284,747 | 2,584 | 2,371,449.6 |
| Kalimantan Timur | 232,651 | 1,678 | 1,830,223.2 |
| Kalimantan Selatan | 178,944 | 1,399 | 1,307,283.5 |
| Jambi | 172,652 | 2,558 | 1,681,198.6 |
| Nusa Tenggara Barat | 147,026 | 1,867 | 1,278,232.1 |
| Jawa Timur | 114,929 | 469 | 543,614.6 |
| Maluku | 87,185 | 527 | 563,152.7 |
| Sulawesi Tengah | 86,830 | 597 | 647,546.5 |
| Sumatera Utara | 76,460 | 558 | 581,426.9 |
| Sulawesi Tenggara | 74,909 | 621 | 610,940.6 |
| Kepulauan Bangka Belitung | 66,693 | 632 | 621,209.7 |
| Aceh | 66,614 | 471 | 520,899.3 |
| Lampung | 66,258 | 409 | 453,970.4 |
| Sulawesi Selatan | 61,508 | 339 | 386,298.9 |
| Sumatera Barat | 46,704 | 386 | 417,637.5 |
| Jawa Barat | 39,451 | 94 | 171,786.4 |
| Kalimantan Utara | 37,997 | 349 | 392,085.3 |
| Jawa Tengah | 33,898 | 67 | 131,838.3 |
| Bengkulu | 24,549 | 121 | 189,138.0 |
| Gorontalo | 22,711 | 88 | 144,085.8 |
| Kepulauan Riau | 22,632 | 201 | 197,108.4 |
| Maluku Utara | 22,444 | 74 | 123,048.6 |
| Sulawesi Barat | 18,125 | 111 | 127,565.6 |
| Sulawesi Utara | 16,977 | 84 | 105,464.0 |
| Papua Pegunungan | 13,096 | 105 | 105,708.8 |
| Banten | 11,883 | 15 | 42,748.4 |
| Papua Barat | 7,835 | 34 | 51,186.7 |
| Papua | 7,048 | 11 | 39,377.1 |
| Papua Tengah | 6,778 | 20 | 46,153.2 |
| Papua Barat Daya | 4,847 | 12 | 26,812.3 |
| Bali | 2,676 | 46 | 20,069.2 |
| DKI Jakarta | 1,007 | 2 | 2,610.6 |
| DI Yogyakarta | 863 | 0 | 2,748.2 |
| Tidak Terpetakan | 114 | 0 | 574.6 |
