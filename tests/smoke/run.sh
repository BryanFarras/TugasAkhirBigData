#!/usr/bin/env bash
# Gerbang infrastruktur: Spark <-> Kafka/HDFS/HBase, lalu Hive membaca Parquet di HDFS.
# Jalankan dari root repo setelah `docker compose up -d --wait`.
set -euo pipefail

cleanup() {
  docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --delete --if-exists --topic smoke-connectivity >/dev/null 2>&1 || true
  docker exec spark python3 -c "
import happybase
c = happybase.Connection('hbase', 9090)
if b'smoke_connectivity' in c.tables():
    c.delete_table('smoke_connectivity', disable=True)
" || true
  docker exec namenode hdfs dfs -rm -r -f -skipTrash /smoke >/dev/null 2>&1 || true
}

cleanup
trap cleanup EXIT

docker exec spark spark-submit tests/smoke/spark_connectivity.py 2>&1 | grep -E '^SMOKE|Exception|Error'

beeline() {
  # beeline Hive 4.2.1 gagal start tanpa terminal, karena itu dipakai `docker exec -t`.
  docker exec -t hive beeline -u jdbc:hive2://localhost:10000/default -n hive \
    --silent=true --showHeader=false --outputformat=tsv2 -e "$1" | tr -d '\r' | sed '/^SLF4J/d'
}

beeline "DROP TABLE IF EXISTS smoke_connectivity"
beeline "CREATE EXTERNAL TABLE smoke_connectivity (value STRING)
         STORED AS PARQUET LOCATION 'hdfs://namenode:8020/smoke/parquet'"
# SUM memaksa Hive menjalankan job Tez yang membaca isi file, bukan hanya metadata.
# `|| true`: kalau query gagal, outputnya tetap ditampilkan oleh blok di bawah.
output=$(beeline "SELECT COUNT(*), SUM(CAST(value AS BIGINT)) FROM smoke_connectivity") || true
beeline "DROP TABLE smoke_connectivity" >/dev/null

if ! grep -qxF $'1500\t1124250' <<<"$output"; then
  echo "$output" | tail -30
  echo "SMOKE FAIL hive"
  exit 1
fi
echo "SMOKE hive count=1500 sum=1124250"
echo "SMOKE PASS hive<->hdfs"
