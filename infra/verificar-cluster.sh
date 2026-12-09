#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_dir"

if [[ ! -f docker-compose.yml ]]; then
  printf 'Falta docker-compose.yml; el clúster no está configurado\n' >&2
  exit 1
fi

docker compose config --quiet

kafka_cli() {
  local script="$1"
  shift
  docker compose exec -T -e 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' \
    kafka "/opt/kafka/bin/$script" "$@"
}

hdfs_probe=""
kafka_probe=""
cleanup() {
  if [[ -n "$hdfs_probe" ]]; then
    docker compose exec -T namenode hdfs dfs -rm -f "$hdfs_probe" >/dev/null 2>&1 || true
  fi
  if [[ -n "$kafka_probe" ]]; then
    kafka_cli kafka-topics.sh --bootstrap-server kafka:29092 \
      --delete --topic "$kafka_probe" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

report="$(docker compose exec -T namenode hdfs dfsadmin -report)"
case "$report" in
  *'Live datanodes (1)'*) ;;
  *) printf 'HDFS no informa un datanode activo\n' >&2; exit 1 ;;
esac
for zone in /raw /processed /models; do
  docker compose exec -T namenode hdfs dfs -test -d "$zone"
done

topics="$(kafka_cli kafka-topics.sh --bootstrap-server kafka:29092 --list)"
for topic in casos-reportados clima alertas-riesgo; do
  case $'\n'"$topics"$'\n' in
    *$'\n'"$topic"$'\n'*) ;;
    *) printf 'No existe el tópico %s\n' "$topic" >&2; exit 1 ;;
  esac
done

probe_id="$(date +%s)-$$"
hdfs_probe="/raw/.verificacion-$probe_id"
printf 'hidrovigia-ok\n' | docker compose exec -T namenode hdfs dfs -put - "$hdfs_probe"
kafka_probe="verificacion-$probe_id"
kafka_cli kafka-topics.sh --bootstrap-server kafka:29092 --create \
  --topic "$kafka_probe" --partitions 1 --replication-factor 1
printf '{"verificacion":"ok"}\n' | kafka_cli kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic "$kafka_probe" \
  --producer-property max.block.ms=10000 \
  --producer-property request.timeout.ms=5000 \
  --producer-property delivery.timeout.ms=15000

# Repetir el inicio debe conservar los datos que ya existen.
docker compose run --rm --no-deps init
[[ "$(docker compose exec -T namenode hdfs dfs -cat "$hdfs_probe")" == 'hidrovigia-ok' ]]
received="$(kafka_cli kafka-console-consumer.sh --bootstrap-server kafka:29092 \
  --topic "$kafka_probe" --from-beginning --max-messages 1 --timeout-ms 15000)"
[[ "$received" == '{"verificacion":"ok"}' ]]
kafka_cli kafka-topics.sh --bootstrap-server kafka:29092 --delete --topic "$kafka_probe"
kafka_probe=""
printf 'HDFS y Kafka: lectura, escritura e inicio repetible verificados\n'

docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --driver-memory 512m \
  --executor-memory 512m \
  --conf spark.driver.host=spark-master \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max=1 \
  --conf spark.executor.cores=1 \
  /opt/infra/pruebas/verificar-spark.py

python3 - <<'PY'
import json
from urllib.request import urlopen

with urlopen("http://localhost:9870/", timeout=10) as response:
    assert response.status == 200
with urlopen("http://localhost:8080/json/", timeout=10) as response:
    master = json.load(response)
assert any(worker["state"] == "ALIVE" for worker in master["workers"])
with urlopen("http://localhost:8081/", timeout=10) as response:
    assert response.status == 200
with urlopen("http://localhost:8082/actuator/health", timeout=10) as response:
    assert json.load(response)["status"] == "UP"
print("Interfaces locales de HDFS, Spark y Kafka UI verificadas")
PY

printf 'Clúster verificado correctamente\n'
