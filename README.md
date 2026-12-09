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

Están disponibles la estructura inicial del repositorio, una plantilla de
configuración y los pasos para comprobar el acceso a Earth Engine.
El clúster, las ingestas y el procesamiento integrado están pendientes de
implementación.

## Estructura del repositorio

```text
.env.example           # plantilla sin credenciales
.gitignore
README.md
infra/                 # futura configuración e inicio del clúster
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

La arquitectura prevista incluye las zonas HDFS `/raw`, `/processed` y
`/models`, Kafka en modo KRaft, Kafka UI y Spark. El despliegue se
documentará cuando esté implementado.

Las salidas previstas son `/processed/casos`, `/processed/clima` y
`/processed/features` en Parquet, particionados por `anio` y `semana_epi`.
Las variables de cada fila usarán únicamente información disponible hasta
esa semana. El esquema se documentará en `docs/diccionario-datos.md`.

Cada script de ingesta tendrá un comando de ejecución documentado.

## Referencias de configuración

- [Instalación de la API de Python de Earth Engine](https://developers.google.com/earth-engine/guides/python_install)
- [Autenticación e inicialización de Earth Engine](https://developers.google.com/earth-engine/guides/auth)
- [earthengine-api 1.7.56 en PyPI](https://pypi.org/project/earthengine-api/1.7.56/)
