# HidroVigía

Proyecto académico de alerta temprana de brotes de **dengue** y
**leptospirosis** después de inundaciones en Ecuador. El objetivo es estimar
el riesgo con 2 a 4 semanas de anticipación y entregar un ranking de
provincias a intervenir.

- **Unidad de análisis:** provincia × semana epidemiológica, para las 24
  provincias del país.
- **Entrenamiento previsto:** 2020–2024.
- **Prueba prevista:** 2025–2026, con separación temporal.

## Estado del proyecto

Están disponibles el clúster local con HDFS, Kafka y Spark, su comprobación
funcional, una plantilla de configuración y los pasos para comprobar el
acceso a Earth Engine. Las ingestas y el procesamiento integrado están
pendientes de implementación.

## Estructura del repositorio

```text
.env.example           # plantilla sin credenciales
.gitignore
README.md
docker-compose.yml
infra/
  hadoop/              # imagen, configuración, arranque y salud de HDFS
  init/                # creación repetible de zonas y tópicos
  pruebas/             # comprobación distribuida de Spark y Parquet
  verificar-cluster.sh # comprobación funcional del clúster
ingesta/
  geo/                 # límites, población y catálogo provincial
  msp/                 # gacetas de dengue y leptospirosis
  clima/               # temperatura y humedad de Open-Meteo
  chirps/              # lluvia diaria
  sentinel/            # scripts de Earth Engine para Sentinel-1
spark/
  batch/               # limpieza, integración y variables
docs/
  capturas/            # evidencias de ejecución
data/                  # datos descargados y generados
```

## Levantar el clúster local

Requisitos: Docker Engine con Docker Compose y acceso a Internet para la
primera descarga de imágenes. Esta configuración se comprobó en ARM64 con
Docker Desktop 4.99.0, Docker Engine 29.9.3, Compose 5.7.0 y 8 GiB de RAM
asignados a Docker. Las imágenes publicadas incluyen ARM64 y AMD64.

Desde la raíz del repositorio:

```bash
docker compose up -d
docker compose ps --all
```

La primera ejecución construye las imágenes de HDFS e inicio. El arranque
espera a que HDFS y Kafka estén disponibles antes de crear sus zonas y
tópicos; después inicia Spark. Los seis servicios deben quedar saludables.
El contenedor `init` termina con **Exited (0)**: indica que completó su
trabajo.

Para esperar también a que terminen las comprobaciones de disponibilidad:

```bash
docker compose up -d --wait --wait-timeout 240
```

### Servicios y recursos

| Servicio | Versión o imagen base | Límite de RAM |
| --- | --- | --- |
| HDFS NameNode | `ghcr.io/apache/hadoop:3.5.0` | 640 MiB |
| HDFS DataNode | `ghcr.io/apache/hadoop:3.5.0` | 512 MiB |
| Kafka, broker y controlador KRaft | `apache/kafka:4.1.2` | 1024 MiB |
| Kafka UI | `ghcr.io/kafbat/kafka-ui:v1.5.1` | 512 MiB |
| Spark master, Java 17 y Python 3 | `apache/spark:3.5.10-java17-python3` | 1280 MiB |
| Spark worker, Java 17 y Python 3 | `apache/spark:3.5.10-java17-python3` | 2048 MiB |
| Inicio, ejecución temporal | Hadoop 3.5.0 y herramientas Kafka 4.1.2 | 512 MiB |

Las imágenes base están fijadas por versión y digest SHA-256 en el Compose
y los Dockerfiles. Los límites suman 6016 MiB en los servicios permanentes,
con 512 MiB adicionales durante el inicio. El worker ofrece 2 núcleos y
1024 MiB a los ejecutores de Spark.

### Accesos

| Interfaz | Dirección local |
| --- | --- |
| HDFS NameNode | [localhost:9870](http://localhost:9870) |
| Spark master | [localhost:8080](http://localhost:8080) |
| Spark worker | [localhost:8081](http://localhost:8081) |
| Kafka UI, consulta de tópicos y mensajes | [localhost:8082](http://localhost:8082) |
| Kafka desde el equipo anfitrión | `localhost:9092` |

Los puertos publicados se limitan a `127.0.0.1`. Kafka UI funciona en modo
de consulta. Dentro de la red de Compose, las conexiones son
`hdfs://namenode:9000`, `kafka:29092` y `spark://spark-master:7077`.

### Zonas y tópicos

El inicio crea `/raw`, `/processed` y `/models` en HDFS y los tópicos
`casos-reportados`, `clima` y `alertas-riesgo`. Cada tópico tiene 3
particiones y factor de replicación 1, correspondiente al único broker.

Para consultar lo creado:

```bash
docker compose exec -T namenode hdfs dfs -ls /
docker compose exec -T -e 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' \
  kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Para repetir el inicio conservando las zonas, los tópicos y sus datos:

```bash
docker compose run --rm --no-deps init
```

### Comprobar el funcionamiento

Con el clúster saludable, Bash y Python 3 disponibles:

```bash
bash infra/verificar-cluster.sh
```

La comprobación usa datos temporales propios para verificar lectura y
escritura HDFS, producción y consumo Kafka, conservación de datos al repetir
el inicio, ejecución Python en el worker de Spark, Parquet en HDFS y las
interfaces locales. Al terminar correctamente muestra
`Clúster verificado correctamente` y limpia sus datos temporales.

Para consultar el estado y los últimos registros:

```bash
docker compose ps --all
docker compose logs --tail=100
```

### Detener y volver a levantar

```bash
docker compose down
docker compose up -d
```

Los volúmenes con los metadatos y bloques de HDFS y los registros de Kafka
se conservan con `down`. Eliminar esos volúmenes, por ejemplo mediante
`down -v`, elimina sus datos. El NameNode solo se formatea automáticamente
cuando su directorio de almacenamiento está vacío.

### Evidencias de ejecución

![Figura 1. Clúster local en Docker Desktop](docs/capturas/01-docker-cluster.jpg)

![Figura 2. Zonas de HDFS en la interfaz del NameNode](docs/capturas/02-hdfs-directorios.jpg)

## Preparar Earth Engine desde un entorno nuevo

Requisitos: Python 3.12 y un proyecto de Google Cloud con Earth Engine
habilitado, registrado para uso no comercial académico y con acceso al
Community Tier. Entorno comprobado: Python 3.12.16 y `earthengine-api`
1.7.56.

Ejecutar los comandos desde la raíz del repositorio, en Bash o Zsh.

### 1. Crear y activar el entorno

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install earthengine-api==1.7.56
```

Si el entorno ya existe y tiene instalada la API, basta con activarlo.

### 2. Configurar el proyecto

Crear `.env` sin sobrescribir uno existente y preparar la carpeta de datos:

```bash
cp -n .env.example .env
mkdir -p data
```

Editar `.env` y reemplazar `tu-proyecto-earth-engine` por el ID del proyecto
registrado en Earth Engine. Cargar la variable en la sesión:

```bash
set -a
source .env
set +a
```

La librería de Earth Engine no carga `.env` automáticamente; los comandos
anteriores exportan `EE_PROJECT` para la prueba de esta sesión.

### 3. Autenticar y seleccionar el proyecto

```bash
earthengine authenticate --auth_mode=localhost
earthengine set_project "$EE_PROJECT"
```

En el navegador, elegir la cuenta con acceso al proyecto y completar la
autorización.

### 4. Verificar Sentinel-1 sobre Ecuador

Con el entorno activo y `EE_PROJECT` cargado:

```bash
python - <<'PY'
import os
import ee

ee.Initialize(project=os.environ["EE_PROJECT"])
imagenes = (
    ee.ImageCollection("COPERNICUS/S1_GRD")
    .filterBounds(ee.Geometry.Point([-78.5, -0.2]))
    .filterDate("2023-01-01", "2024-01-01")
    .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VH"))
    .limit(5)
)
cantidad = imagenes.size().getInfo()
if cantidad < 1:
    raise RuntimeError("No se encontraron imágenes de prueba sobre Quito en 2023")
print(f"Imágenes de prueba sobre Quito en 2023 (máximo 5): {cantidad}")
PY
```

La consulta debe devolver entre 1 y 5 imágenes; el resultado comprobado
fue **5**. El procesamiento del agua está pendiente de implementación.

## Datos y salidas previstas

Las fuentes previstas son las gacetas del MSP para casos, Open-Meteo para
temperatura y humedad, CHIRPS desde ERDDAP o UCSB para lluvia, Sentinel-1
en Earth Engine para agua y cartografía y población de INEC o HDX.

La arquitectura local incluye las zonas HDFS `/raw`, `/processed` y
`/models`, Kafka en modo KRaft, Kafka UI y Spark.

Las salidas previstas son `/processed/casos`, `/processed/clima` y
`/processed/features` en Parquet, particionados por `anio` y `semana_epi`.
Las variables de cada fila usarán únicamente información disponible hasta
esa semana. El esquema se documentará en `docs/diccionario-datos.md`.

Cada script de ingesta tendrá un comando de ejecución documentado.

## Referencias de configuración

- [Instalación de la API de Python de Earth Engine](https://developers.google.com/earth-engine/guides/python_install)
- [Autenticación e inicialización de Earth Engine](https://developers.google.com/earth-engine/guides/auth)
- [earthengine-api 1.7.56 en PyPI](https://pypi.org/project/earthengine-api/1.7.56/)
