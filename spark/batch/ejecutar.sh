#!/usr/bin/env bash
# Ejecuta las pruebas y los trabajos batch de Spark en el clúster de Docker Compose.
#   spark/batch/ejecutar.sh pruebas     pruebas con Spark local dentro del contenedor spark-master
#   spark/batch/ejecutar.sh integrar    /raw -> /processed/casos y /processed/clima
#   spark/batch/ejecutar.sh variables   /processed/casos y /processed/clima -> /processed/features
#   spark/batch/ejecutar.sh todo        pruebas, integrar y variables, en ese orden (predeterminado)
# Los argumentos adicionales se pasan al trabajo, por ejemplo: ejecutar.sh integrar --hasta 2026-SE43
set -euo pipefail
cd "$(dirname "$0")/../.."

enviar() {
  docker compose exec -T -e PYTHONDONTWRITEBYTECODE=1 spark-master /opt/spark/bin/spark-submit "$@"
}

pruebas() {
  enviar --master 'local[2]' --conf spark.ui.enabled=false /opt/spark-batch/pruebas.py
}

trabajo() {
  local script="$1"
  shift
  enviar --master spark://spark-master:7077 \
    --driver-memory 512m --executor-memory 512m \
    --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 \
    --conf spark.cores.max=2 --conf spark.executor.cores=2 \
    --conf spark.sql.shuffle.partitions=8 \
    --py-files /opt/spark-batch/calendario.py,/opt/spark-batch/comun.py \
    "/opt/spark-batch/$script" "$@"
}

accion="${1:-todo}"
[[ $# -gt 0 ]] && shift
case "$accion" in
  pruebas) pruebas ;;
  integrar) trabajo integrar.py "$@" ;;
  variables) trabajo variables.py "$@" ;;
  todo)
    if [[ $# -gt 0 ]]; then
      echo "«todo» no admite argumentos; páselos a integrar o variables por separado" >&2
      exit 2
    fi
    pruebas && trabajo integrar.py && trabajo variables.py
    ;;
  *)
    echo "Uso: $0 [pruebas|integrar|variables|todo] [argumentos del trabajo]" >&2
    exit 2
    ;;
esac
