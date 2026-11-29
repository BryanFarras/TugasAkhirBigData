-- Tabel eksternal Hive di atas Parquet hasil batch. Menghapus tabelnya tidak menghapus data.
-- Katalog Hive hilang saat container dibuat ulang, jadi skrip ini aman dan perlu diulang:
--   storage/hive.sh storage/schema/hive_tables.sql
DROP TABLE IF EXISTS hotspot_silver;
CREATE EXTERNAL TABLE hotspot_silver (
  hotspot_id STRING, grid_id STRING, latitude DOUBLE, longitude DOUBLE,
  bright_ti4 DOUBLE, bright_ti5 DOUBLE, scan DOUBLE, track DOUBLE, acq_time STRING,
  satellite STRING, confidence STRING, frp DOUBLE, daynight STRING, source_type INT,
  provinsi STRING, pulau STRING
)
PARTITIONED BY (acq_date DATE)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/silver/hotspot';
MSCK REPAIR TABLE hotspot_silver;

DROP TABLE IF EXISTS gold_province_daily;
CREATE EXTERNAL TABLE gold_province_daily (
  acq_date DATE, provinsi STRING, pulau STRING, satellite STRING,
  hotspot_count BIGINT, critical_count BIGINT, total_frp DOUBLE, max_frp DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/gold/province_daily';

DROP TABLE IF EXISTS ref_provinsi;
CREATE EXTERNAL TABLE ref_provinsi (
  provinsi STRING, pulau STRING, wilayah_gambut STRING, luas_gambut_ha DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/gold/ref_provinsi';
