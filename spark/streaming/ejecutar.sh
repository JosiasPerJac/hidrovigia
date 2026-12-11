#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

comunes=/opt/spark-batch/calendario.py,/opt/spark-batch/comun.py,/opt/spark-batch/variables.py
archivos="$comunes,/opt/spark-ml/etiquetas.py,/opt/spark-ml/modelos.py"
if [[ "${1:-}" == pruebas && $# -eq 1 ]]; then
  docker compose exec -T -e PYTHONDONTWRITEBYTECODE=1 spark-master /opt/spark/bin/spark-submit \
    --master 'local[2]' --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=4 \
    --py-files "$archivos,/opt/spark-streaming/alertas.py" /opt/spark-streaming/test_alertas.py
  exit
fi

docker compose exec -T -e PYTHONDONTWRITEBYTECODE=1 spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --driver-memory 512m --executor-memory 512m \
  --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max=2 --conf spark.executor.cores=2 --conf spark.sql.shuffle.partitions=8 \
  --py-files "$archivos" /opt/spark-streaming/alertas.py "$@"
