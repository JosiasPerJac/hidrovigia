#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

if [[ "${1:-}" == pruebas && $# -eq 1 ]]; then
  docker compose exec -T -e PYTHONDONTWRITEBYTECODE=1 spark-master /opt/spark/bin/spark-submit \
    --master 'local[2]' --conf spark.ui.enabled=false \
    --py-files /opt/spark-batch/calendario.py,/opt/spark-batch/comun.py,/opt/productores/reproducir.py \
    /opt/productores/test_reproducir.py
  exit
fi

docker compose exec -T -e PYTHONDONTWRITEBYTECODE=1 spark-master /opt/spark/bin/spark-submit \
  --master 'local[2]' --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=4 \
  --py-files /opt/spark-batch/calendario.py,/opt/spark-batch/comun.py \
  /opt/productores/reproducir.py "$@"
