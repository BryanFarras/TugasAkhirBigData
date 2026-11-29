# Sumber Data

| Data | Sumber | Lisensi / atribusi | Dipakai untuk |
|---|---|---|---|
| Arsip VIIRS 375 m Indonesia 2012-2025 (S-NPP, NOAA-20) | NASA FIRMS, arsip per negara; daftar file dan checksum di `firms_manifest.csv` | Wajib mencantumkan NASA FIRMS sebagai sumber | Data utama |
| Batas provinsi ADM1 2017 | geoBoundaries (asal OpenStreetMap, Wambacher) | ODbL 1.0, © OpenStreetMap contributors | `ref_province_cells.csv` |
| Batas kabupaten ADM2 2020 | geoBoundaries (asal BPS, WFP, OCHA ROAP) | CC BY 3.0 IGO | Pemekaran provinsi di Papua |
| `ref_gambut_2011.csv` | Wahyunto, Nugroho, K., & Agus, F. (2014), Tabel 2, hlm. 43, dalam Agus dkk. (ed.), diolah dari Ritung dkk. (2011) | © Badan Litbang Pertanian; dikutip dengan atribusi | Luas lahan gambut |
| `ref_grid_provinsi.csv` | Berkas bawaan tim | Sumber asli tidak diketahui | Tidak dipakai pipeline; hanya pembanding di audit |

`ref_province_cells.csv` adalah turunan data OpenStreetMap, sehingga mengikuti ODbL.

Pemetaan provinsi memakai `ref_province_cells.csv`, bukan `ref_grid_provinsi.csv`.
Alasannya ada di `../report/data_quality/REF_GRID_AUDIT.md`.

## Luas lahan gambut

Rujukan lengkap: Agus, F., Anda, M., Jamil, A., & Masganti (ed.). (2014). *Lahan Gambut
Indonesia: Pembentukan, Karakteristik, dan Potensi Mendukung Ketahanan Pangan* (edisi
revisi). IAARD Press, Badan Penelitian dan Pengembangan Pertanian.
<https://luk.tsipil.ugm.ac.id/rawa/2014FahmuddinAgus-LahanGambutIndonesia.pdf>

Data primernya: Ritung, S., dkk. (2011), peta lahan gambut skala 1:250.000, Balai Besar
Litbang Sumberdaya Lahan Pertanian. Total 14.905.475 ha.

Batasan yang harus disebut di laporan:

- Hanya Sumatera, Kalimantan, dan Papua. Sumbernya menyatakan gambut di pulau lain,
  misalnya Sulawesi, belum dipetakan; kosong berarti tidak ada data, bukan nol.
- Memakai provinsi tahun 2011. Kalimantan Utara tergabung di Kalimantan Timur, dan enam
  provinsi di Papua tergabung dalam dua wilayah. Angkanya tidak dipecah.
- Ada pemutakhiran yang lebih baru (sekitar 13,43 juta ha, peta 2019), tetapi tabel per
  provinsi dari sumber primernya belum berhasil diperoleh.
- Angka lama di `ref_grid_provinsi.csv` jauh berbeda (Riau 92.000 ha dibanding 3.867.413 ha).
