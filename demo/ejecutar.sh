#!/usr/bin/env bash
# Ensayo aislado de siete semanas de HidroVigía.
set -euo pipefail
cd "$(dirname "$0")/.."

accion="${1:-}"
id="${2:-}"
if [[ $# -ne 2 || ! "$id" =~ ^demo-[a-z0-9]+(-[a-z0-9]+)*$ || ${#id} -gt 40 ]]; then
  printf 'Uso: bash demo/ejecutar.sh {iniciar|reproducir|verificar|detener} demo-ID\n' >&2
  exit 2
fi

estado="/streaming/$id"
tablero="hidrovigia-tablero-$id"
flujo="hidrovigia-flujo-$id"
periodo=(--desde 2025-SE06 --hasta 2025-SE12)

hdfs() {
  docker compose exec -T namenode hdfs dfs "$@"
}

activo() {
  [[ "$(docker inspect --format '{{.State.Running}}' "$1" 2>/dev/null)" == true ]]
}

detener() {
  if activo "$1"; then
    docker stop --time 20 "$1" >/dev/null
  fi
}

cerrar_tableros_anteriores() {
  local namenode proyecto candidatos contenedor nombre enlaces
  namenode="$(docker compose ps -q namenode)"
  proyecto="$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$namenode")"
  if [[ -z "$proyecto" ]]; then
    printf 'No se pudo identificar el proyecto de Docker Compose.\n' >&2
    return 1
  fi

  candidatos="$(docker ps \
    --filter "label=com.docker.compose.project=$proyecto" \
    --filter 'label=com.docker.compose.service=dashboard' \
    --filter 'label=com.docker.compose.oneoff=True' \
    --format '{{.ID}} {{.Names}}')"
  while read -r contenedor nombre; do
    [[ "$nombre" =~ ^hidrovigia-tablero-demo-[a-z0-9]+(-[a-z0-9]+)*$ && "$nombre" != "$tablero" ]] || continue
    enlaces="$(docker port "$contenedor" 8501/tcp 2>/dev/null)" || continue
    grep -Fxq '127.0.0.1:8502' <<< "$enlaces" || continue
    printf 'Cerrando el tablero anterior: %s\n' "$nombre"
    detener "$contenedor"
  done <<< "$candidatos"
}

case "$accion" in
  iniciar)
    docker compose up -d --wait --wait-timeout 240
    for archivo in /processed/casos/_control.json /processed/clima/_control.json \
      /raw/geo/limites_provincias.geojson /models/hidrovigia/metricas.json; do
      if ! hdfs -test -f "$archivo"; then
        printf 'Falta %s. Completa la preparación indicada en el README.\n' "$archivo" >&2
        exit 1
      fi
    done
    if hdfs -test -e "$estado"; then
      printf 'El identificador %s ya tiene estado en HDFS. Elige uno nuevo.\n' "$id" >&2
      exit 1
    fi

    cerrar_tableros_anteriores
    docker compose run --detach --rm --no-deps --name "$tablero" --publish 127.0.0.1:8502:8501 \
      --env "HIDROVIGIA_ALERTAS=$estado/alertas" dashboard >/dev/null
    if ! bash spark/streaming/ejecutar.sh --contenedor "$flujo" --estado "$estado" --reproduccion-id "$id"; then
      detener "$tablero"
      exit 1
    fi
    printf 'Tablero de la demo: http://localhost:8502/\nFlujo de Spark: docker logs -f %s\n' "$flujo"
    ;;
  reproducir)
    if ! activo "$flujo" || ! activo "$tablero"; then
      printf 'Primero inicia el flujo y el tablero para %s.\n' "$id" >&2
      exit 1
    fi
    if hdfs -test -e "$estado/_reproduccion_iniciada"; then
      printf 'Este identificador ya se usó para publicar. Usa uno nuevo para repetir la demo.\n' >&2
      exit 1
    fi
    hdfs -mkdir -p "$estado"
    hdfs -touchz "$estado/_reproduccion_iniciada"
    bash kafka/productores/ejecutar.sh ambos "${periodo[@]}" --pausa 4 --id-reproduccion "$id"
    ;;
  verificar)
    bash kafka/productores/ejecutar.sh ambos "${periodo[@]}" --verificar-id "$id"
    detener "$flujo"
    bash spark/streaming/ejecutar.sh --hasta-agotar --estado "$estado" --reproduccion-id "$id"
    reporte="$(bash spark/streaming/ejecutar.sh --verificar --estado "$estado")"
    printf '%s\n' "$reporte"
    if ! grep -Eq '"alertas_hdfs": *144, "mensajes_kafka": *144, "duplicados_kafka": *0' <<< "$reporte"; then
      printf 'La demo esperaba 144 alertas coincidentes y sin duplicados.\n' >&2
      exit 1
    fi
    ;;
  detener)
    detener "$flujo"
    detener "$tablero"
    ;;
  *)
    printf 'Acción desconocida: %s\n' "$accion" >&2
    exit 2
    ;;
esac
