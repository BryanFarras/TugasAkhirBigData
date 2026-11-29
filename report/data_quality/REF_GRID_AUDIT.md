# Audit Pemetaan Provinsi

Dibuat oleh `storage/audit_ref_grid.py`. Acuan: poligon geoBoundaries (ADM1 2017 dari
OpenStreetMap; ADM2 2020 dari BPS untuk pemekaran Papua), 38 provinsi.

Sampel acak 20,303 deteksi kebakaran vegetasi (seed 1); 34 jatuh di luar poligon dan tidak dihitung.

## Perbandingan

| Cara memetakan provinsi | Cocok dengan poligon |
|---|---|
| Tabel lama `ref_grid_provinsi.csv` (grid 1 derajat) | 71.6% |
| Grid 1 derajat terbaik yang mungkin (batas atas) | 93.4% |
| **Tabel baru `ref_province_cells.csv` (grid 0,1 derajat)** | **99.1%** |

Tabel baru dibangun dari poligon yang sama, jadi angkanya mengukur kesalahan akibat
ukuran grid, bukan ketepatan poligon di lapangan. Cek independen ada di
`tests/test_province_grid.py` (koordinat kota).

## Rincian tabel lama

| Hasil | Deteksi | Persen |
|---|---|---|
| Provinsi cocok | 14,517 | 71.6% |
| Provinsi salah | 2,692 | 13.3% |
| Grid tidak ada di tabel | 3,060 | 15.1% |

| Provinsi sebenarnya | Menurut tabel lama | Deteksi |
|---|---|---|
| Kalimantan Barat | Kalimantan Tengah | 517 |
| Kalimantan Selatan | Kalimantan Tengah | 265 |
| Jambi | Kepulauan Bangka Belitung | 226 |
| Riau | Sumatera Utara | 146 |
| Kalimantan Tengah | Kalimantan Barat | 113 |
| Jambi | Sumatera Selatan | 97 |
| Sumatera Selatan | Jambi | 93 |
| Kalimantan Timur | Kalimantan Utara | 91 |

## Delapan provinsi teratas pada sampel

- Menurut poligon: Kalimantan Tengah 14.4%, Kalimantan Barat 12.3%, Sumatera Selatan 10.9%, Riau 10.0%, Nusa Tenggara Timur 8.0%, Papua Selatan 6.2%, Kalimantan Timur 5.0%, Kalimantan Selatan 3.8%.
- Menurut tabel lama (dari titik yang terpetakan): Kalimantan Tengah 20.8%, Sumatera Selatan 12.6%, Kalimantan Barat 10.7%, Nusa Tenggara Timur 9.4%, Papua Selatan 7.3%, Kalimantan Timur 5.7%, Jawa Timur 3.5%, Nusa Tenggara Barat 3.4%.
