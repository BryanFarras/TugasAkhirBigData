# Audit Tabel Referensi Grid Provinsi

Dibuat oleh `storage/audit_ref_grid.py`. Batas provinsi: geoBoundaries IDN ADM1 versi
disederhanakan (2017, 34 provinsi, sumber OpenStreetMap, lisensi ODbL).

Sampel acak 20,303 deteksi kebakaran vegetasi (seed 1); 29 jatuh di luar poligon (pesisir) dan tidak dihitung.

| Hasil | Deteksi | Persen |
|---|---|---|
| Provinsi cocok | 14,581 | 71.9% |
| Provinsi salah | 2,628 | 13.0% |
| Grid tidak ada di tabel | 3,065 | 15.1% |

## Pembanding

Grid kasar pasti salah untuk sebagian titik di sel yang memotong dua provinsi.

| Cara memetakan provinsi | Cocok |
|---|---|
| `ref_grid_provinsi.csv` (grid 1 derajat) | 71.9% |
| Grid 1 derajat terbaik yang mungkin (batas atas) | 93.4% |
| Grid 0,1 derajat dari poligon | 99.0% |

Angka pembanding diukur terhadap poligon yang sama, jadi tidak mencerminkan kesalahan
poligon yang disederhanakan itu sendiri.

## Kesalahan label terbanyak

| Provinsi sebenarnya | Menurut tabel | Deteksi |
|---|---|---|
| Kalimantan Barat | Kalimantan Tengah | 517 |
| Kalimantan Selatan | Kalimantan Tengah | 265 |
| Jambi | Kepulauan Bangka Belitung | 226 |
| Riau | Sumatera Utara | 146 |
| Kalimantan Tengah | Kalimantan Barat | 113 |
| Jambi | Sumatera Selatan | 97 |
| Sumatera Selatan | Jambi | 93 |
| Kalimantan Timur | Kalimantan Utara | 91 |

## Delapan provinsi teratas

- Menurut batas asli: Kalimantan Tengah 14.4%, Kalimantan Barat 12.3%, Sumatera Selatan 10.9%, Riau 10.0%, Nusa Tenggara Timur 8.0%, Papua 6.7%, Kalimantan Timur 5.0%, Kalimantan Selatan 3.8%.
- Menurut tabel grid (dari titik yang terpetakan): Kalimantan Tengah 20.8%, Sumatera Selatan 12.6%, Kalimantan Barat 10.7%, Nusa Tenggara Timur 9.4%, Papua 7.8%, Kalimantan Timur 5.7%, Jawa Timur 3.5%, Nusa Tenggara Barat 3.4%.
