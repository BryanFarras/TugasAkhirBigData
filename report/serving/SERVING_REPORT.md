# Laporan Serving Layer

Dibuat oleh `tests/serving_gate.py` terhadap API dan dashboard di Docker Compose.

## Gerbang

| Pemeriksaan | Hasil | Angka |
|---|---|---|
| semua komponen sehat | LULUS |  |
| total deteksi dan darurat = Hive | LULUS | 4,554,085 deteksi, 47,507 darurat |
| total FRP = Hive | LULUS |  |
| coverage = Hive | LULUS |  |
| angka tiap provinsi = Hive | LULUS | 39 provinsi |
| tren tahunan S-NPP = Hive | LULUS | 14 tahun |
| filter satu minggu = Hive | LULUS | 43,738 deteksi |
| jumlah harian, mingguan, bulanan, tahunan konsisten | LULUS | {'daily': 4554085, 'weekly': 4554085, 'monthly': 4554085, 'yearly': 4554085} |
| zona kerawanan lengkap | LULUS | 371 grid |
| prioritas lengkap dan urut | LULUS | 263 grid, 2023-10-01 sampai 2023-10-07 |
| tingkat tiap grid sesuai aturan | LULUS |  |
| titik terbaru lengkap dan urut waktu | LULUS | 1,000 baris, terbaru ('2025-09-09', '1854' |
| setiap titik punya provinsi dan koordinat | LULUS |  |
| pencarian per grid | LULUS | g083106, 11 baris |
| alert darurat sesuai aturan | LULUS | 32 baris |
| klaster di atas 100 MW dan tidak tumpang tindih | LULUS | 52 kejadian |
| alert darurat per provinsi lengkap | LULUS | Kalimantan Barat, 12 baris |
| klaster per provinsi | LULUS | Nusa Tenggara Timur, 26 kejadian |
| parameter salah dibalas 422 | LULUS | 10 kasus |
| HBase mati dibalas 503 dan health degraded | LULUS | [503, 503, 503], degraded |
| dashboard di Docker sehat | LULUS |  |
| halaman peta: ringkasan, peta, dan dua tabel peringatan | LULUS | ['1.000', '10', '6.702'] |
| halaman peta: banner klaster sesuai data API | LULUS | ada klaster |
| halaman peta: zona kerawanan bisa dinyalakan | LULUS |  |
| halaman peta: filter provinsi | LULUS |  |
| halaman analitik: ringkasan, tiga grafik, dan tabel | LULUS | ['3.350.961', '38.014', '28.177.096', '78%'] |
| halaman analitik: filter provinsi | LULUS |  |
| halaman prioritas: tabel rencana, unduhan CSV, dan peta | LULUS | ['10', '20', '175.000'] |
| halaman prioritas: kebutuhan darurat tidak ikut berubah dengan slider | LULUS | ['10', '20', '175.000'] |
| halaman status: semua komponen baik | LULUS | ['✅ baik', '✅ baik', '✅ baik', '✅ baik'] |
| API mati: dashboard menampilkan pesan, bukan crash | LULUS |  |

## Latensi API (milidetik)

30 request berurutan per baris dari host, setelah satu request pemanasan. Batas: rata-rata di bawah 150 ms. Rata-rata seluruh baris: 33.7 ms.

| Endpoint | Rata-rata | p95 | Maksimum |
|---|---|---|---|
| /hotspots/recent | 13.0 | 19.9 | 20.7 |
| /hotspots/recent?limit=1000 | 90.7 | 147.9 | 148.2 |
| /hotspots/recent?grid_id=g083106 | 6.7 | 8.0 | 8.0 |
| /alerts/critical?limit=200 | 12.9 | 24.1 | 25.6 |
| /alerts/clusters?limit=200 | 17.4 | 21.8 | 25.3 |
| /alerts/clusters?limit=200&provinsi=Riau | 10.6 | 13.5 | 14.1 |
| /alerts/critical?limit=200&provinsi=Riau | 8.4 | 11.1 | 11.1 |
| /analytics/coverage | 9.7 | 12.6 | 13.3 |
| /analytics/provinces | 46.6 | 59.3 | 64.2 |
| /analytics/provinces?satellite=all&start_date=2023-10-01&end_date=2023-10-07 | 25.2 | 33.6 | 34.9 |
| /analytics/trends?granularity=daily&satellite=all | 97.8 | 137.8 | 144.3 |
| /analytics/trends?granularity=monthly | 53.3 | 63.6 | 76.3 |
| /analytics/trends?granularity=yearly&provinsi=Riau | 48.6 | 63.8 | 68.0 |
| /grids/risk | 5.5 | 8.5 | 9.7 |
| /priority?top_n=10 | 10.2 | 15.4 | 15.5 |
| /health | 82.4 | 101.6 | 112.9 |
