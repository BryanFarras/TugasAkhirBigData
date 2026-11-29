#!/usr/bin/env bash
# Kosongkan speed layer untuk memulai demo dari nol. MENGHAPUS: topic hotspot-stream dan
# hotspot-dlq, checkpoint dan bronze di HDFS (/pipeline), serta tabel HBase hotspot*.
# Arsip mentah, data ternormalisasi, dan tabel gate_* tidak disentuh.
#   streaming/reset_pipeline.sh --yes
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" != "--yes" ]; then
  sed -n '2,5p' "$0"
  echo "Tambahkan --yes untuk menjalankan."
  exit 1
fi

docker compose stop streaming
for topic in hotspot-stream hotspot-dlq; do
  docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --delete --if-exists --topic "$topic"
done
docker exec namenode hdfs dfs -rm -r -f -skipTrash /pipeline
docker exec spark python3 -c "
from storage.hbase_sink import TABLES
import happybase
connection = happybase.Connection('hbase', 9090, timeout=120000)
for name in TABLES:
    if name.encode() in connection.tables():
        connection.delete_table(name, disable=True)
"
# kafka-init membuat ulang topic, lalu streaming membuat ulang tabelnya.
docker compose up -d --wait streaming
echo "Pipeline kosong dan siap menerima data."
