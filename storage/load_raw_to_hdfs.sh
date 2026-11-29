#!/usr/bin/env bash
# Muat arsip FIRMS mentah ke HDFS, lalu cocokkan SHA-256 tiap file dengan manifes.
#   storage/load_raw_to_hdfs.sh
set -euo pipefail
cd "$(dirname "$0")/.."

target=/data/raw/firms

tar -C data/raw/firms -c --exclude='*.part' . | docker exec -i namenode bash -c "
  set -e
  rm -rf /tmp/firms && mkdir /tmp/firms && tar -x -C /tmp/firms
  hdfs dfs -mkdir -p $target
  hdfs dfs -put -f /tmp/firms/*.csv $target/
  rm -rf /tmp/firms
"

actual=$(docker exec namenode bash -c "
  for file in \$(hdfs dfs -ls -C $target/*.csv); do
    echo \"\$(basename \$file),\$(hdfs dfs -cat \$file | sha256sum | cut -d' ' -f1)\"
  done
" | sort)
expected=$(awk -F, 'NR > 1 { print $1 "," $4 }' data/firms_manifest.csv | sort)

if [ "$actual" != "$expected" ]; then
  diff <(echo "$expected") <(echo "$actual") || true
  echo "GAGAL: isi HDFS tidak sama dengan manifes"
  exit 1
fi
echo "OK: $(wc -l <<<"$actual") file di HDFS $target cocok dengan manifes"
