-- Query analitik batch. Teks yang sama dijalankan oleh Hive (Tez) dan Spark SQL,
-- lalu hasilnya dibandingkan oleh tests/batch_gate.py.

-- name: per_provinsi
SELECT provinsi,
       COUNT(*) AS deteksi,
       SUM(CASE WHEN confidence = 'high' AND frp >= 20 THEN 1 ELSE 0 END) AS darurat,
       ROUND(SUM(frp), 1) AS total_frp
FROM hotspot_silver
WHERE source_type = 0
GROUP BY provinsi
ORDER BY deteksi DESC, provinsi;

-- name: tren_tahunan_snpp
-- Satu satelit saja: NOAA-20 baru ada sejak 2018 sehingga total dua satelit tidak sebanding.
SELECT YEAR(acq_date) AS tahun,
       COUNT(*) AS deteksi,
       ROUND(AVG(frp), 3) AS rata_frp
FROM hotspot_silver
WHERE source_type = 0 AND satellite = 'N'
GROUP BY YEAR(acq_date)
ORDER BY tahun;

-- name: energi_provinsi_bergambut
-- Seluruh deteksi di provinsi yang punya lahan gambut, bukan hanya yang jatuh di gambut.
SELECT p.wilayah_gambut,
       MAX(p.luas_gambut_ha) AS luas_gambut_ha,
       COUNT(*) AS deteksi,
       ROUND(SUM(s.frp), 1) AS total_frp
FROM hotspot_silver s
JOIN ref_provinsi p ON s.provinsi = p.provinsi
WHERE s.source_type = 0 AND p.wilayah_gambut IS NOT NULL
GROUP BY p.wilayah_gambut
ORDER BY total_frp DESC, p.wilayah_gambut;

-- name: satu_minggu
-- Filter pada kolom partisi: hanya tujuh folder tanggal yang perlu dibaca.
SELECT provinsi,
       COUNT(*) AS deteksi,
       ROUND(SUM(frp), 1) AS total_frp
FROM hotspot_silver
WHERE acq_date BETWEEN DATE '2023-10-01' AND DATE '2023-10-07' AND source_type = 0
GROUP BY provinsi
ORDER BY deteksi DESC, provinsi;

-- name: total_silver
SELECT COUNT(*) AS deteksi,
       SUM(CASE WHEN confidence = 'high' AND frp >= 20 THEN 1 ELSE 0 END) AS darurat,
       ROUND(SUM(frp), 0) AS total_frp
FROM hotspot_silver
WHERE source_type = 0;

-- name: total_gold
SELECT SUM(hotspot_count) AS deteksi,
       SUM(critical_count) AS darurat,
       ROUND(SUM(total_frp), 0) AS total_frp
FROM gold_province_daily;
