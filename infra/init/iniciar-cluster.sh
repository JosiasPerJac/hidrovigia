#!/usr/bin/env bash
set -euo pipefail

hdfs dfs -mkdir -p /raw /processed /models
for topic in casos-reportados clima alertas-riesgo; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
    --create --if-not-exists --topic "$topic" \
    --partitions 3 --replication-factor 1
done

printf 'Zonas HDFS y tópicos disponibles\n'
hdfs dfs -ls /
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
