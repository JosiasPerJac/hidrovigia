#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

enviar() {
  docker compose exec -T -e PYTHONDONTWRITEBYTECODE=1 spark-master /opt/spark/bin/spark-submit "$@"
}

comunes=/opt/spark-batch/calendario.py,/opt/spark-batch/comun.py
accion="${1:-etiquetas}"
[[ $# -gt 0 ]] && shift
case "$accion" in
  etiquetas)
    enviar --master spark://spark-master:7077 \
      --driver-memory 512m --executor-memory 512m \
      --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 \
      --conf spark.cores.max=2 --conf spark.executor.cores=2 --conf spark.sql.shuffle.partitions=8 \
      --py-files "$comunes" /opt/spark-ml/etiquetas.py "$@"
    ;;
  pruebas)
    enviar --master 'local[2]' --conf spark.ui.enabled=false \
      --conf spark.sql.shuffle.partitions=4 --py-files "$comunes,/opt/spark-ml/etiquetas.py" \
      /opt/spark-ml/test_etiquetas.py
    ;;
  *)
    printf 'Uso: bash spark/ml/ejecutar.sh [etiquetas|pruebas]\n' >&2
    exit 2
    ;;
esac
