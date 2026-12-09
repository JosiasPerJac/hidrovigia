#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
  namenode)
    storage=/var/lib/hadoop/name
    if [[ ! -f "$storage/current/VERSION" ]]; then
      if [[ -n "$(find "$storage" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
        printf 'El directorio del namenode tiene datos sin VERSION; se rechaza el formateo automático\n' >&2
        exit 1
      fi
      hdfs namenode -format -nonInteractive
    fi
    exec hdfs namenode
    ;;
  datanode)
    exec hdfs datanode
    ;;
  *)
    printf 'Servicio HDFS no válido: %s\n' "${1:-}" >&2
    exit 1
    ;;
esac
