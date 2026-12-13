#!/usr/bin/env bash
set -euo pipefail

modo="${1:-demo}"
paquete="${2:-data/hidrovigia-datos-v1-handoff.tar.gz}"
id="${3:-demo-$(date -u +%Y%m%d-%H%M%S)-$RANDOM}"

uso() {
  printf '%s\n' \
    'Uso: bash demo/desplegar.sh [servicios | preparar [paquete] | demo [paquete] [demo-id]]' \
    '  servicios  Arranca HDFS, Kafka, Spark y el tablero principal.' \
    '  preparar   Arranca los servicios y prepara los datos y modelos.' \
    '  demo       Prepara el entorno, ejecuta la demo y deja visible su tablero.'
}

error() {
  printf '%s\n' "$*" >&2
  exit 1
}

case "$modo" in
  servicios) [[ $# -eq 1 ]] || { uso >&2; exit 2; } ;;
  preparar) [[ $# -le 2 ]] || { uso >&2; exit 2; } ;;
  demo)
    [[ $# -le 3 && "$id" =~ ^demo-[a-z0-9]+(-[a-z0-9]+)*$ && ${#id} -le 40 ]] \
      || { uso >&2; exit 2; }
    ;;
  -h|--help) uso; exit 0 ;;
  *) uso >&2; exit 2 ;;
esac

# Git Bash no debe convertir rutas HDFS ni rutas internas de los contenedores.
export MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*'

# Resolver el paquete desde la terminal que invocó el script, antes de cambiar de directorio.
if [[ $# -ge 2 && -f "$paquete" ]]; then
  paquete="$(cd -- "$(dirname -- "$paquete")" && pwd)/$(basename -- "$paquete")"
fi
cd -- "$(dirname -- "$0")/.."

docker compose version >/dev/null || error 'Instala Docker Compose v2.'
docker info --format '{{.ServerVersion}}' >/dev/null || error 'Inicia Docker y comprueba que tu usuario puede acceder al motor.'

printf '\n== Servicios ==\n'
docker compose up -d --build --wait --wait-timeout 240
printf '%s\n' \
  'Tablero principal: http://localhost:8501/' \
  'Kafka UI:          http://localhost:8082/' \
  'Spark master:      http://localhost:8080/' \
  'HDFS NameNode:     http://localhost:9870/'
[[ "$modo" == servicios ]] && exit 0

hdfs() {
  docker compose exec -T namenode hdfs dfs "$@"
}

destinos=(/processed/casos /processed/clima /processed/features /raw/geo)
controles=(_control.json _control.json _control.json limites_provincias.geojson)
faltantes=()
for i in "${!destinos[@]}"; do
  ruta="${destinos[i]}"
  if hdfs -test -f "$ruta/${controles[i]}" &&
    { [[ "$ruta" != /raw/geo ]] || hdfs -test -f /raw/geo/catalogo_provincias.csv; }; then
    continue
  fi
  if hdfs -test -e "$ruta"; then
    error "La ruta $ruta está incompleta. Revisa sus archivos en HDFS antes de importar."
  fi
  faltantes+=("$ruta")
done

if (( ${#faltantes[@]} )); then
  [[ -f "$paquete" ]] || error "Se necesita el paquete de datos en $paquete. Consulta los requisitos del README."
  printf '\n== Importación del paquete ==\n'
  cargador=$(cat <<'BASH'
set -euo pipefail
local_tmp=$(mktemp -d /tmp/hidrovigia-paquete.XXXXXXXX)
[[ "$local_tmp" =~ ^/tmp/hidrovigia-paquete\.[[:alnum:]]{8}$ ]]
hdfs_tmp="/processed/.${local_tmp##*/}"
bloqueo=/processed/.hidrovigia-importacion
bloqueado=0
creado=0
limpiar() {
  if (( creado )); then
    hdfs dfs -rm -r -f -skipTrash "$hdfs_tmp" >/dev/null 2>&1 || true
  fi
  if (( bloqueado )); then
    hdfs dfs -rmdir "$bloqueo" >/dev/null 2>&1 || true
  fi
  rm -rf -- "$local_tmp"
}
trap limpiar EXIT

cat > "$local_tmp/paquete.tar.gz"
printf '%s  %s\n' c5faa39f885230cb2f75aeed9bb093e5ff00eaac895d72760af87b8e63e789bb \
  "$local_tmp/paquete.tar.gz" | sha256sum -c -
tar -xzf "$local_tmp/paquete.tar.gz" -C "$local_tmp"
origen="$local_tmp/hidrovigia-datos-v1-handoff"
if ! hdfs dfs -mkdir "$bloqueo"; then
  printf 'No se pudo reservar la importación en %s. Comprueba si hay otra carga en curso.\n' "$bloqueo" >&2
  exit 1
fi
bloqueado=1
hdfs dfs -mkdir "$hdfs_tmp"
creado=1
for ruta in "$@"; do
  if hdfs dfs -test -e "$ruta"; then
    printf 'La ruta %s apareció durante la carga. Se conserva su contenido.\n' "$ruta" >&2
    exit 1
  fi
  printf 'Importando %s\n' "$ruta"
  hdfs dfs -put -t 8 "$origen$ruta" "$hdfs_tmp/"
  hdfs dfs -mv "$hdfs_tmp/${ruta##*/}" "$ruta"
  hdfs dfs -count "$ruta"
done
BASH
)
  docker compose exec -T namenode bash -c "$cargador" -- "${faltantes[@]}" < "$paquete"
else
  printf '\nSe reutilizan los datos cargados en HDFS.\n'
fi

printf '\n== Etiquetas y modelos ==\n'
if hdfs -test -f /models/hidrovigia/metricas.json; then
  printf 'Se reutilizan los modelos publicados en HDFS.\n'
else
  if ! hdfs -test -f /processed/etiquetas/_control.json; then
    bash spark/ml/ejecutar.sh etiquetas
  fi
  bash spark/ml/ejecutar.sh modelos
fi

[[ "$modo" == preparar ]] && exit 0

printf '\n== Reproducción %s ==\n' "$id"
bash demo/ejecutar.sh iniciar "$id"
bash demo/ejecutar.sh reproducir "$id"
bash demo/ejecutar.sh verificar "$id"
printf '\nDemo verificada en http://localhost:8502/\n'
printf 'Identificador: %s\nPara cerrar el tablero de la demo: bash demo/ejecutar.sh detener %s\n' "$id" "$id"
