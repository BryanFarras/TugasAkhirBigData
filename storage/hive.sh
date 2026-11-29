#!/usr/bin/env bash
# Jalankan SQL di HiveServer2: dari file atau langsung.
#   storage/hive.sh storage/schema/hive_tables.sql
#   storage/hive.sh -e "SELECT COUNT(*) FROM hotspot_silver"
set -euo pipefail

if [ "${1:-}" = "-e" ]; then
  sql=$2
else
  # `beeline -f` berhenti di tengah file saat dijalankan lewat pseudo-terminal,
  # jadi isi file (tanpa baris komentar) dikirim lewat -e.
  sql=$(sed '/^[[:space:]]*--/d' "${1:?pakai: storage/hive.sh FILE.sql | -e \"SQL\"}")
fi

# beeline Hive 4.2.1 gagal start tanpa terminal, karena itu dipakai `docker exec -t`.
docker exec -t hive beeline -u jdbc:hive2://localhost:10000/default -n hive \
  --silent=true --outputformat=tsv2 -e "$sql" | tr -d '\r' | sed '/^SLF4J/d'
