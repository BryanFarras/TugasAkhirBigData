# Sumber Data

| Data | Sumber | Lisensi / atribusi | Dipakai untuk |
|---|---|---|---|
| Arsip VIIRS 375 m Indonesia 2012-2025 (S-NPP, NOAA-20) | NASA FIRMS, arsip per negara; daftar file dan checksum di `firms_manifest.csv` | Wajib mencantumkan NASA FIRMS sebagai sumber | Data utama |
| Batas provinsi ADM1 2017 | geoBoundaries (asal OpenStreetMap, Wambacher) | ODbL 1.0, © OpenStreetMap contributors | `ref_province_cells.csv` |
| Batas kabupaten ADM2 2020 | geoBoundaries (asal BPS, WFP, OCHA ROAP) | CC BY 3.0 IGO | Pemekaran provinsi di Papua |
| `ref_grid_provinsi.csv` | Berkas bawaan tim | Sumber asli belum terverifikasi | Hanya kolom `luas_gambut_ha` per provinsi, disalin ke `ref_provinsi.csv` |

`ref_province_cells.csv` adalah turunan data OpenStreetMap, sehingga mengikuti ODbL.

Pemetaan provinsi memakai `ref_province_cells.csv`, bukan `ref_grid_provinsi.csv`.
Alasannya ada di `../report/data_quality/REF_GRID_AUDIT.md`.
