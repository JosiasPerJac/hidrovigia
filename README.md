# HidroVigía

Proyecto académico de alerta temprana de brotes de **dengue** y
**leptospirosis** después de inundaciones en Ecuador. El objetivo es estimar
el riesgo con 2 a 4 semanas de anticipación y entregar un ranking de
provincias a intervenir.

Para ejecutar el recorrido completo, sigue la [demo local](#repetir-la-demo). El [guion del video](docs/guion-video.md) indica qué mostrar en pantalla.

- **Unidad de análisis:** provincia × semana epidemiológica, para las 24
  provincias del país.
- **Entrenamiento previsto:** 2020–2024.
- **Prueba prevista:** 2025–2026, con separación temporal.

## Estado del proyecto

Están disponibles el clúster local con HDFS, Kafka y Spark, su comprobación
funcional, una plantilla de configuración y los pasos para comprobar el
acceso a Earth Engine. La ingesta geográfica genera el catálogo de las 24
provincias, sus límites y la densidad de población, con carga verificada en
HDFS. También están disponibles la descarga de gacetas del MSP, la
extracción de casos provinciales con cobertura parcial documentada, la
temperatura y humedad de ERA5 (Open-Meteo), la lluvia de CHIRPS v3 y el
porcentaje de agua estancada de Sentinel-1, todas con carga verificada en
HDFS. Dos trabajos de Spark integran esas fuentes en `/processed/casos`,
`/processed/clima` y `/processed/features`, en Parquet particionado y
descritos en el [diccionario de datos](docs/diccionario-datos.md). El
[informe](docs/informe.md) documenta la arquitectura, la evaluación temporal
de los modelos, la reproducción histórica y las limitaciones del prototipo.

El trabajo de etiquetado agrega `/processed/etiquetas` con los objetivos de
brote para dengue y leptospirosis y los detalles del canal endémico.
Los productores reproducen los históricos de casos y clima en Kafka.
Spark Structured Streaming consume los dos tópicos y guarda las alertas en
HDFS y Kafka.
El dashboard local muestra el mapa provincial, el ranking de alertas y la
serie semanal de casos y lluvia.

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
  comun/               # pesos de malla, semanas epidemiológicas y carga HDFS
  geo/                 # límites, población y catálogo provincial
  msp/                 # gacetas de dengue y leptospirosis
  clima/               # temperatura y humedad ERA5 de Open-Meteo
  chirps/              # lluvia diaria CHIRPS v3
  sentinel/            # agua estancada con Sentinel-1 en Earth Engine
spark/
  batch/               # integración y variables con rezagos en Spark
  ml/                  # etiquetas de brote, entrenamiento y evaluación
  streaming/           # unión de casos y clima, inferencia y alertas
kafka/
  productores/        # reproducción de históricos y verificación en Kafka
dashboard/            # portal local en HTML y API de solo lectura
demo/                 # arranque, reproducción y verificación de la demo
docs/
  capturas/            # evidencias de ejecución
  figuras/             # diagrama de arquitectura (SVG y PNG)
  informe.md           # informe académico y evidencias de ejecución
  generar-informe-word.py # genera el informe en Word desde informe.md
  generar-informe.py   # genera el informe en PDF con ReportLab
  portada/             # logotipos de la carátula del informe
  guion-video.md       # guion de la demostración en video
  diccionario-datos.md # esquema de las salidas de Spark
  fecha-corte*.md      # cortes y cobertura de cada fuente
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

La primera ejecución construye las imágenes de HDFS, inicio, Spark y el dashboard. El arranque
espera a que HDFS y Kafka estén disponibles antes de crear sus zonas y
tópicos; después inicia Spark. Los siete servicios deben quedar saludables.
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
| Portal, servidor Python | `python:3.12-slim-bookworm` | 640 MiB |
| Inicio, ejecución temporal | Hadoop 3.5.0 y herramientas Kafka 4.1.2 | 512 MiB |

Las imágenes base están fijadas por versión y digest SHA-256 en el Compose
y los Dockerfiles. Los límites suman 6656 MiB en los servicios permanentes,
con 512 MiB adicionales durante el inicio. El worker ofrece 2 núcleos y
1024 MiB a los ejecutores de Spark. El código de `spark/batch` se monta en
modo de solo lectura en `/opt/spark-batch` dentro de los contenedores de
Spark.

### Accesos

| Interfaz | Dirección local |
| --- | --- |
| HDFS NameNode | [localhost:9870](http://localhost:9870) |
| Spark master | [localhost:8080](http://localhost:8080) |
| Spark worker | [localhost:8081](http://localhost:8081) |
| Kafka UI, consulta de tópicos y mensajes | [localhost:8082](http://localhost:8082) |
| Dashboard de riesgo provincial | [localhost:8501](http://localhost:8501) |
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
fue **5**. El cálculo del agua se describe en
[Agua estancada (Sentinel-1)](#agua-estancada-sentinel-1).

## Cargar límites y población provincial

Requiere Python 3.12, el entorno virtual y Docker Desktop en ejecución.
Desde la raíz del repositorio:

```bash
source .venv/bin/activate
python -m pip install -r ingesta/geo/requirements.txt
docker compose up -d --wait --wait-timeout 240 namenode datanode
python ingesta/geo/cargar_geo.py
```

Para esta ingesta basta con HDFS. El script descarga las fuentes a
`data/geo/fuentes/`, comprueba sus SHA-256 y genera las salidas en
`data/geo/`. Una copia local válida se reutiliza. Si una fuente cambia de
contenido, la ejecución se detiene para revisar su edición.

Después carga los dos originales, el catálogo, los límites normalizados
y los metadatos en `/raw/geo`. Cada archivo se vuelve a leer desde HDFS
para comparar su SHA-256 con la copia local. Repetir el comando sustituye
esos archivos y conserva los demás contenidos de HDFS. Un fallo de carga
debe resolverse repitiendo el comando antes de consumir sus salidas; los
metadatos se cargan al final.

Para descargar y generar únicamente las copias locales, con HDFS detenido:

```bash
python ingesta/geo/cargar_geo.py --sin-hdfs
```

### Fuentes y criterios

- **Límites:** [Ecuador COD-AB de HDX](https://data.humdata.org/dataset/cod-ab-ecu),
  versión 01, capa `ecu_admin1.geojson`. Sus metadatos indican creación el
  30 de mayo de 2017 y validez desde el 24 de julio de 2019. Atribución:
  OCHA ROLAC, OCHA FIS y HDX; licencia CC BY-IGO. Se conserva esta edición
  como referencia espacial fija para todo el periodo de análisis.
- **Población:** [proyecciones INEC, revisión 2012](https://www.ecuadorencifras.gob.ec/proyecciones-poblacionales-2010-2020/),
  archivo de provincias, sexos y áreas, hoja `PROYECCION FINAL`, bloque
  `POBLACIÓN TOTAL`, columna 2020. Atribución: INEC; licencia CC BY 4.0.
  Es una proyección fija de ambos sexos y áreas urbana y rural, publicada
  antes del periodo de análisis. No representa población anual ni cifras
  observadas de un censo. La densidad conserva esta referencia 2020.

Los nombres se guardan en mayúsculas, sin tildes y con espacios simples.
`SANTO DOMINGO` se normaliza a `SANTO DOMINGO DE LOS TSACHILAS`. El código
INEC se obtiene de `adm1_srcid` (`EC01` a `EC24`), comprobando su nombre;
`adm1_pcode` es otro identificador de HDX y no se utiliza como código INEC.

Las fuentes incluyen una categoría adicional de **zonas no delimitadas**
(`EC90` en la cartografía), que no es una provincia. Se conserva en los
originales y se registra su exclusión en los metadatos, sin reasignar sus
41 907 habitantes. El control de población es:
**17 468 736 en las 24 provincias + 41 907 = 17 510 643 del total nacional**.
Esta categoría queda fuera de las uniones provinciales y del área de los
polígonos normalizados.

El área se calcula sobre el elipsoide WGS84 en km², sumando islas y
restando huecos. Los límites se exportan en longitud y latitud (CRS84).
La ejecución rechaza geometrías inválidas, códigos o nombres desconocidos,
duplicados, provincias faltantes y totales de población inconsistentes.

### Salidas

| Ruta bajo `/raw/geo` y `data/geo` | Contenido |
| --- | --- |
| `fuentes/limites_hdx_2017.geojson.zip` | Archivo HDX original, con todos sus niveles |
| `fuentes/poblacion_inec_revision2012.xlsx` | Libro INEC original |
| `catalogo_provincias.csv` | 24 filas, una por provincia |
| `limites_provincias.geojson` | 24 polígonos múltiples, con las propiedades del catálogo |
| `metadatos.json` | URL, edición, fecha de descarga UTC, SHA-256, unidades y controles |

El CSV contiene `provincia_cod` (texto de dos dígitos), `provincia` (texto),
`area_km2` (decimal), `poblacion` (entero) y `densidad_pob` (decimal,
`poblacion / area_km2`, en hab/km²). Al leerlo, declarar `provincia_cod`
como texto para conservar el cero inicial. El año de referencia se guarda
en `metadatos.json`.

Comprobaciones:

```bash
python -m unittest ingesta.geo.test_cargar_geo -v
docker compose exec -T namenode hdfs dfs -ls -R /raw/geo
docker compose exec -T namenode hdfs dfs -cat /raw/geo/catalogo_provincias.csv
```

## Descargar gacetas del MSP

Requiere Python 3.12 y acceso a Internet. Docker puede permanecer apagado
durante la descarga. Desde la raíz del repositorio:

```bash
source .venv/bin/activate
python -m pip install -r ingesta/msp/requirements.txt
python -m ingesta.msp.descargar_gacetas
```

El comando consulta los índices oficiales de
[gacetas vectoriales](https://www.salud.gob.ec/gacetas-vectoriales/) y
[enfermedades zoonóticas](https://www.salud.gob.ec/enfermedades-zoonoticas/)
del Ministerio de Salud Pública de Ecuador y sigue sus enlaces anuales de
2020–2026. Las dos colecciones contienen los informes de dengue y
leptospirosis, respectivamente. No construye nombres de PDF por tanteo:
conserva los enlaces reales, incluso cuando cambian de formato o el año
del directorio de subida es distinto del año declarado en el índice.

La ejecución usa hasta tres conexiones simultáneas. Al abrir cada URL,
reintenta hasta tres veces los fallos de red o respuestas HTTP transitorias.
Una respuesta solo se guarda como PDF después de comprobar su encabezado,
estructura y páginas. El límite por archivo es de 50 MiB.

Para limitar una ejecución o reducir las conexiones:

```bash
python -m ingesta.msp.descargar_gacetas --anios 2020 2021 --series vectoriales --hilos 1
```

### Inventario y conservación de originales

Las salidas quedan en `data/msp/`:

| Ruta | Contenido |
| --- | --- |
| `pdf/<sha256>.pdf` | Originales verificados, identificados por su contenido |
| `paginas/<sha256>.html` | Copias de los índices generales y anuales consultados |
| `cache/` | URL, SHA-256 y validadores HTTP de cada descarga correcta |
| `ejecuciones/` | Inventario JSON completo de cada ejecución |
| `inventario.json` | Último inventario, con fuentes, fechas UTC y advertencias |
| `inventario.csv` | Colección, año y semana declarados, URL, estado y archivo local |
| `faltantes.csv` | Filas sin descarga correcta, conservando la razón |

Al repetir el comando se comprueban los SHA-256 locales y se consulta si
los PDF cambiaron mediante ETag o Last-Modified, cuando el servidor los
ofrece. Una respuesta HTTP 304 conserva el original y su fecha de descarga.
Si el contenido cambia, se guarda con otro SHA-256 y se conserva la versión
anterior; los inventarios de cada ejecución permiten rastrear ambas.
Distintos enlaces con contenido idéntico comparten una única copia PDF.
Un bloqueo impide ejecutar dos descargas a la vez sobre el mismo directorio,
para conservar la coherencia entre los inventarios y los recibos.

La semana y el año proceden de la **etiqueta del índice**, todavía
pendientes de contrastar con el contenido del PDF antes de extraer casos.
Se conservan las etiquetas SE 53 cuando aparecen. No se renumeran semanas
ni se decide su correspondencia con fechas a partir del nombre del archivo.
El inventario identifica contenidos asociados a varias semanas para su
revisión y descarta los documentos de otras colecciones, como los informes
exclusivos de fiebre amarilla.

### Ausencias y errores

Los huecos se enumeran desde SE 1 hasta la mayor semana enlazada en los
índices consultados de cada año, considerando ambas colecciones. Este
criterio detecta huecos entre publicaciones; **no acredita la cobertura
completa del calendario** ni clasifica semanas posteriores como faltantes.

- `descargado`: PDF validado y disponible localmente.
- `sin_enlace_en_indices`: semana sin enlace en los índices consultados;
  no demuestra que el MSP nunca haya publicado una gaceta.
- `indice_no_disponible`: no se pudo consultar o interpretar el índice;
  la disponibilidad de sus semanas queda sin comprobar.
- `error_http` o `error_red`: enlace encontrado cuya descarga falló.
- `pdf_invalido`: respuesta que no pasó la validación del PDF.

Los faltantes no se transforman en casos cero. Los errores de descarga o
de interpretación producen salida 1 y se registran en el inventario; una
ejecución correcta puede seguir teniendo semanas sin enlace. Para volver a
consultar un problema transitorio se repite el mismo comando.

Pruebas sin consultar el MSP, con un servidor temporal en `127.0.0.1`:

```bash
python -m unittest ingesta.msp.test_descargar_gacetas -v
```

Esta descarga conserva fuentes; la extracción de conteos es un comando
separado.

## Extraer casos del MSP y cargar HDFS

Requiere los originales descargados, las dependencias de
`ingesta/msp/requirements.txt` y `data/geo/catalogo_provincias.csv`, generado
por la ingesta de cartografía. Desde la raíz, con el entorno activado:

```bash
python -m ingesta.msp.extraer_casos --permitir-cobertura-parcial
python -m ingesta.msp.documentar_corte
docker compose up -d --wait namenode datanode
python -m ingesta.msp.subir_hdfs
```

La extracción tiene **cobertura parcial**. La opción explícita acepta los
huecos registrados y mantiene todos los controles. Sin ella, el extractor
devuelve código 1 si algún original no se valida o hay versiones en
conflicto, aunque conserva sus salidas para revisión. Los fallos de lectura,
integridad o catálogo devuelven error también con la opción. La cobertura
por año y enfermedad y las semanas sin datos completos están en
[fecha de corte](docs/fecha-corte.md); no se acredita una serie continua
2020–2026. La descarga y la extracción local funcionan sin Docker.

El lector usa geometría de palabras de PDF con pdfplumber. Comprueba el
periodo de la enfermedad contra el índice y las columnas de la tabla;
el intervalo previo debe terminar en la semana inmediatamente anterior.
Normaliza las provincias al catálogo de 24 códigos INEC y exige que sus
conteos igualen el control nacional de la tabla. Las tasas no se convierten
a casos. Las clasificaciones de dengue se suman solo en columnas que
publican conteos. Una estructura no reconocida queda pendiente de revisión,
sin interpretar automáticamente sus valores.

El total tabular es el control primario. Cuando el lector reconoce una
cifra narrativa del mismo año y semana, guarda también ese control y
registra la discrepancia si difiere; no cubre todas las redacciones posibles.

Los semanales publicados tienen prioridad; los acumulados se diferencian
solo contra la semana consecutiva anterior del mismo año. Un salto o una
revisión negativa queda sin valor semanal, con su motivo. Los blancos y
las provincias omitidas solo se deducen como cero cuando los conteos no
negativos conocidos ya igualan el total nacional. Los duplicados idénticos
no multiplican casos y las versiones discrepantes se excluyen. No se
rellena una semana con información de un informe posterior.

### Tablas y controles

| Ruta bajo `data/msp/` y `/raw/msp/` | Contenido |
| --- | --- |
| `tablas/dengue.csv` | Conteos provinciales de dengue aceptados |
| `tablas/leptospirosis.csv` | Conteos provinciales de leptospirosis aceptados |
| `tablas/control.json` | Periodos, controles nacionales, incidencias, versiones y cobertura |
| `tablas/documentos.csv` | Estado, huella, URL y página por original |

Cada fila CSV contiene `enfermedad`, `provincia_cod` (texto de dos dígitos),
`provincia`, `anio`, `semana_epi`, `casos_semana`, `casos_acumulados`,
`metodo`, `estado`, `provincia_omitida`, `sha256` y `pagina`. Un valor vacío
de `casos_semana` es desconocido. Solo las filas con `estado=ok` aportan
casos semanales verificados. Las tablas son datos de ingesta con trazabilidad;
la integración posterior debe tratar explícitamente los huecos.

Las palabras y resultados intermedios se guardan localmente en
`data/msp/extraccion/`. Los resultados se invalidan al cambiar el código
del extractor y se separan por colección. El control se publica al final
con las huellas del inventario y las tres tablas CSV. La documentación y
la carga rechazan archivos de ejecuciones distintas o incompletas. Un
bloqueo compartido impide descargar, extraer, documentar y cargar a la vez
sobre los mismos archivos.

### Verificar la copia HDFS

La carga selecciona únicamente originales PDF, índices HTML, inventarios
y tablas. Transfiere una copia temporal, relee todos los archivos desde
`/raw/msp` y compara bytes y SHA-256. Solo una comprobación completa genera
el recibo local `data/msp/carga_hdfs.json`. La caché y las carpetas de
inspección no se cargan. Repetir la carga sustituye sus archivos y conserva
los demás contenidos de HDFS. Si falla, repetirla correctamente antes de
consumir las salidas; un recibo anterior no acredita un intento nuevo.

```bash
docker compose exec -T namenode hdfs dfs -ls /raw/msp
docker compose exec -T namenode hdfs dfs -ls /raw/msp/tablas
python -m unittest ingesta.msp.test_extraer_casos ingesta.msp.test_tablas_pdf ingesta.msp.test_integracion_casos ingesta.msp.test_subir_hdfs
```

## Temperatura y humedad (Open-Meteo, ERA5)

Requiere Python 3.12, acceso a Internet y las salidas de la ingesta de
cartografía en `data/geo/`. Desde la raíz, con el entorno activado:

```bash
python -m pip install -r ingesta/clima/requirements.txt
python -m ingesta.clima.openmeteo descargar
python -m ingesta.clima.openmeteo procesar
docker compose up -d --wait namenode datanode
python -m ingesta.clima.openmeteo cargar
```

La fuente es la [API histórica de Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api)
con el modelo `era5` (reanálisis ERA5, malla de 0,25°). Se piden las medias
diarias `temperature_2m_mean` (°C) y `relative_humidity_2m_mean` (%) en el
centro de cada celda ERA5 que toca alguna provincia: 432 celdas, con centros
en múltiplos de 0,25°. El parámetro `elevation=nan` desactiva el reescalado
por altitud, de modo que cada valor corresponde a la celda completa. Los días
son civiles locales: `America/Guayaquil` (UTC−5) en el continente y
`Pacific/Galapagos` (UTC−6) en Galápagos.

El valor provincial es la media de las celdas ponderada por el área
geodésica WGS84 de su intersección con la provincia. La suma de esas áreas
se contrasta con el área del catálogo provincial. El periodo empieza el
29 de diciembre de 2019 (inicio de 2020-SE1) y termina en el último día con
ambas variables en las dos zonas horarias al iniciar la descarga; ese corte
queda fijado en
`solicitudes.json` y se mantiene al reanudar. Los meses más recientes
pueden proceder de ERA5T, la versión preliminar de ERA5.

El uso gratuito de la API está limitado a 600 llamadas por minuto, 5000 por
hora y 10 000 por día, con un coste proporcional a días × variables por
ubicación; el periodo completo cuesta unas 36 llamadas por celda. La descarga
se divide en lotes de 10 celdas, se limita a 500 por minuto, 4500 por hora y
9000 por día UTC, y guarda cada respuesta tal como llega. Al alcanzar el
límite diario termina con código 3 y conserva lo descargado; repetir el
comando después de las 00:00 UTC continúa con los lotes pendientes. Un
rechazo por cuota (HTTP 429) detiene la ejecución sin registrar el lote.
Cada petición se anota antes de enviarse y cuenta para esos límites aunque
su respuesta se rechace o el lote deba repetirse.

Cada respuesta se valida antes de guardarse: celda devuelta, zona horaria,
unidades, fechas exactas del periodo y valores presentes y plausibles.

| Ruta bajo `data/clima/` y `/raw/clima/` | Contenido |
| --- | --- |
| `celdas_era5.csv` | Provincia, celda, centro y área de la intersección (km²) |
| `solicitudes.json` | Parámetros, corte, peticiones enviadas con su coste y registro de cada lote: URL, fecha UTC, coste y SHA-256 |
| `respuestas/lote_NNN.json` | Respuesta original de cada lote |
| `clima_diario.csv` | `temp_media` (°C) y `humedad_media` (%) diarias por provincia |
| `clima_semanal.csv` | Medias por semana epidemiológica |
| `control.json` | Fuente, atribución, periodo, controles y huellas de los archivos |

Atribución: datos meteorológicos de [Open-Meteo.com](https://open-meteo.com/)
(CC BY 4.0), basados en ERA5 del Copernicus Climate Change Service
(Hersbach et al., 2020).

## Lluvia diaria (CHIRPS v3)

Requiere las mismas condiciones. Desde la raíz, con el entorno activado:

```bash
python -m pip install -r ingesta/chirps/requirements.txt
python -m ingesta.chirps.chirps descargar
python -m ingesta.chirps.chirps procesar
docker compose up -d --wait namenode datanode
python -m ingesta.chirps.chirps cargar
```

La fuente es [CHIRPS v3.0](https://data.chc.ucsb.edu/products/CHIRPS/v3.0/)
del Climate Hazards Center (UCSB), producto diario **final** con
desagregación `rnl`, de dominio público. CHIRPS se calcula por péntadas y
el valor diario reparte cada total pentadal según la distribución diaria de
ERA5; las fechas son días civiles UTC. La suma semanal atenúa la
incertidumbre de ese reparto. Se usa la versión 3 porque el Climate Hazards
Center anuncia el retiro de CHIRPS v2 en diciembre de 2026 y la copia v2
publicada en ERDDAP termina el 30 de junio de 2026. No se usan los productos
preliminares ni la copia de Earth Engine.

Cada día es un GeoTIFF global de 7200 × 2400 píxeles de 0,05°, en float32
con compresión LZW y una franja por fila. Cada día se lee con una sola
petición HTTP de varios rangos: el final del archivo, donde está el
directorio TIFF, y las filas que contienen Ecuador, cuya posición se prevé a
partir del día anterior con un margen de 1 MB. Si las filas quedan fuera del
margen, se piden aparte. Se transfieren unos 3 MB por día en lugar de 13 MB.
Si el servidor no admite varios rangos se usan dos peticiones por día, y si
el directorio no está al final se localiza desde la cabecera. Comprueba dimensiones,
compresión, georreferencia y que el archivo no cambie entre rangos (ETag e
`If-Range`). Los valores deben ser −9999 (sin dato) o estar entre 0 y
2000 mm. Las peticiones se espacian y la pausa aumenta si el servidor
responde HTTP 429. Los días se guardan en `cache/` y la descarga se reanuda
desde el primer día pendiente.

Los píxeles se ponderan por el área geodésica de su intersección con cada
provincia (8844 píxeles). Los píxeles sin dato se excluyen y la tabla
diaria informa la fracción del área provincial con dato. El periodo empieza
el 1 de diciembre de 2019, para disponer de cuatro semanas previas a
2020-SE1, y termina en el último día final publicado al iniciar la descarga.
El corte y los días sin archivo quedan fijados en `estado.json`; al reanudar
no se vuelven a pedir los listados. La caché registra sus ventanas de
recorte en `cache/ventanas.json` y no se reutiliza con otras.

| Ruta bajo `data/chirps/` y `/raw/chirps/` | Contenido |
| --- | --- |
| `pesos_pixeles.csv` | Provincia, píxel, centro y área de la intersección (km²) |
| `listados/rnl_AAAA.html` | Listados de UCSB usados para determinar los días publicados |
| `recortes/chirps_v3_rnl_AAAA.npz` | Recortes diarios de Ecuador continental y Galápagos (float32), fechas y ventanas |
| `descargas.csv` | Procedencia por día: URL, ETag, fecha de modificación, rango leído y SHA-256 |
| `lluvia_diaria.csv` | `lluvia_mm` diaria por provincia, fracción de área con dato y estado |
| `lluvia_semanal.csv` | Lluvia acumulada por semana epidemiológica (mm) |
| `control.json` | Fuente, periodo, ventanas, controles y huellas de los archivos |

Los recortes se leen con `numpy.load(..., allow_pickle=False)`. La carpeta
`cache/` es local y no se carga en HDFS.

### Semanas y cortes de las series ambientales

Las dos ingestas agregan con el calendario CDC (domingo a sábado) de
`epiweeks`, igual que los casos. `lluvia_mm` es la suma de siete días;
`temp_media` y `humedad_media` son la media de siete días. Una semana con
algún día sin dato, o que excede el periodo descargado, queda con estado
`incompleta` y sin valor; nunca se rellena con cero. Cada fuente tiene su
propio corte, registrado en su `control.json` y en
[fecha de corte de clima y lluvia](docs/fecha-corte-clima.md).

La carga en HDFS retira primero el `control.json` remoto y el recibo local
`carga_hdfs.json` anteriores, sube los datos, los relee y compara bytes y
SHA-256, y publica el control al final. Si algo falla, el destino queda sin
control: los datos no están acreditados y la carga debe repetirse. Ese documento
se regenera, después de procesar ambas fuentes, con:

```bash
python -m ingesta.comun.documentar_corte_clima
```

Comprobaciones:

```bash
python -m unittest ingesta.comun.test_malla_semanas ingesta.comun.test_hdfs ingesta.comun.test_documentar_corte_clima ingesta.clima.test_openmeteo ingesta.chirps.test_chirps
docker compose exec -T namenode hdfs dfs -ls /raw/clima /raw/chirps
```

## Agua estancada (Sentinel-1)

Requiere el entorno de Earth Engine de la sección anterior, `EE_PROJECT` en
`.env` y las salidas de cartografía en `data/geo/`. Desde la raíz, con el
entorno activado:

```bash
python -m pip install -r ingesta/sentinel/requirements.txt
python -m ingesta.sentinel.sentinel preparar
python -m ingesta.sentinel.sentinel exportar --esperar
python -m ingesta.sentinel.sentinel descargar
python -m ingesta.sentinel.sentinel procesar
python -m ingesta.sentinel.documentar_corte
docker compose up -d --wait namenode datanode
python -m ingesta.sentinel.sentinel cargar
```

La fuente es la colección
[`COPERNICUS/S1_GRD`](https://developers.google.com/earth-engine/datasets/catalog/COPERNICUS_S1_GRD)
de Earth Engine: escenas Sentinel-1 en modo IW, polarización VH, en dB. El
método adapta a una serie semanal la
[práctica recomendada de UN-SPIDER](https://www.un-spider.org/advisory-support/recommended-practices/recommended-practice-google-earth-engine-flood-mapping)
para mapear inundaciones con Sentinel-1: compara cada imagen con una
referencia de la misma órbita y descarta el agua permanente, las pendientes
pronunciadas y los píxeles aislados.

- **Malla:** EPSG:4326 con paso de 0,0009° (unos 100 m) y origen en
  (−92,1°; 1,5°). Los límites provinciales se simplifican a 0,0005°.
- **Referencia:** para cada órbita relativa y pasada, la mediana VH del año
  calendario anterior más reciente con al menos 10 imágenes. Se exporta una
  sola vez como asset, en dB × 100 con enteros de 16 bits. Las imágenes sin
  un año previo que cumpla esa condición se excluyen y se cuentan.
- **Agua nueva:** VH de la imagen / VH de referencia > 1,25 y VH de la
  imagen menor que el de referencia, ambos en dB. Se excluyen el agua
  permanente de JRC Global Surface Water 1.4 (estacionalidad ≥ 10 meses),
  las pendientes ≥ 5° del DEM de HydroSHEDS y las manchas de menos de 8
  píxeles conectados.
- **Semana:** domingo a sábado en hora de Ecuador continental. Un píxel es
  agua si lo es en alguna imagen de la semana y está observado si alguna
  imagen con referencia lo cubre. `pct_agua` es el área con agua dividida
  por el área observada, en porcentaje.
- **Imputación:** si se observa menos del 50 % de la provincia, la semana
  repite el último valor observado y queda marcada con `agua_imputada=true`,
  `semana_origen` y `semanas_desde_observacion`. Antes de la primera
  observación queda sin valor (`sin_observacion`).

`preparar` fija el corte en el sábado de la última semana completa que
termina antes de la última adquisición y al menos cuatro días antes de la
ejecución, para que Earth Engine termine de ingerir las imágenes recientes.
El corte y el plan de referencias quedan en `estado.json` y se mantienen al
repetir los comandos. `exportar` crea en la carpeta `hidrovigia` de los
assets del proyecto las referencias y una tabla por año epidemiológico, solo
para lo que falta. Cada tabla se lanza cuando sus referencias existen y cada
tarea lanzada queda registrada de inmediato en `estado.json`. Una tarea
fallida detiene la espera; una que falló o se canceló en una ejecución
anterior solo se repite con `--relanzar`. `--anios` limita la exportación a
unos años. Un asset generado con otros parámetros se rechaza. La carpeta de
assets es común a cualquier directorio local, y la huella del método
identifica los parámetros, no el código que corre en Earth Engine: si ese
cálculo cambia, hay que mover los assets anteriores antes de exportar de
nuevo.

Cada tabla se valida al descargarse: provincias y semanas completas, método,
fechas, áreas coherentes e imágenes en toda área observada. Si una tabla no
pasa la validación, se retira su copia anterior para no mezclarla con las
nuevas. `procesar` contrasta el área de cada provincia en la malla con el
catálogo (tolerancia del 2 %) y rechaza un año sin ninguna detección de
agua.

El cálculo completo consume unas 67 EECU-h según lo medido: unos 3,6 EECU-s
por imagen en las referencias y unos 20 en las tablas. El nivel Community de
Earth Engine ofrece 150 EECU-h al mes, por lo que conviene exportar primero
un año (`--anios 2023`) y revisar el consumo que informa `exportar`.

| Ruta bajo `data/sentinel/` y `/raw/sentinel/` | Contenido |
| --- | --- |
| `provincias_simplificadas.geojson` | Límites simplificados que se suben a Earth Engine |
| `resultados/agua_AAAA.json` | Tabla anual de Earth Engine: áreas con agua, observada y total (m²) e imágenes por provincia y semana |
| `agua_semanal.csv` | `pct_agua`, áreas (km²), cobertura, imágenes, imputación y estado por provincia y semana |
| `referencias.csv` | Órbita, pasada, año e imágenes de cada referencia, con el consumo de su tarea |
| `control.json` | Fuente, método y su huella, corte, controles, consumo y huellas de los archivos |

`estado.json`, con el plan y las tareas de Earth Engine, es local y no se
carga en HDFS. El corte, la cobertura por año, el resultado por provincia y
las limitaciones están en
[fecha de corte de agua estancada](docs/fecha-corte-sentinel.md).

`ingesta/sentinel/mapa_agua.js` reproduce el mapa de una semana en el
[Code Editor](https://code.earthengine.google.com/) con las referencias y las
provincias ya exportadas: agua nueva, área observada y límites provinciales.
Antes de ejecutarlo se reemplaza `ID_DEL_PROYECTO` por el valor de
`EE_PROJECT`.

![Figura 3. Agua nueva detectada con Sentinel-1 en Los Ríos y Guayas, semana 2023-SE11](docs/capturas/03-earth-engine-agua.jpg)

Comprobaciones:

```bash
python -m unittest ingesta.sentinel.test_sentinel
docker compose exec -T namenode hdfs dfs -ls -R /raw/sentinel
```

Atribución: contiene datos modificados de Copernicus Sentinel (2017–2026 en
el corte actual, incluidas las referencias), procesados en Google Earth
Engine.

## Integración y variables con Spark

Dos trabajos de PySpark leen las tablas semanales de `/raw` y publican tres
conjuntos Parquet en `/processed`, particionados por `anio` y `semana_epi`.
El esquema, las unidades y el significado de los nulos de cada columna
están en el [diccionario de datos](docs/diccionario-datos.md).

| Trabajo | Entradas | Salidas |
| --- | --- | --- |
| `spark/batch/integrar.py` | `/raw/geo`, `/raw/msp/tablas`, `/raw/chirps`, `/raw/clima`, `/raw/sentinel` | `/processed/casos` y `/processed/clima`, de 2019-SE49 a 2026-SE43 |
| `spark/batch/variables.py` | `/processed/casos`, `/processed/clima` y el catálogo de `/raw/geo` | `/processed/features`, de 2020-SE01 a 2026-SE43 |

Con el clúster levantado:

```bash
spark/batch/ejecutar.sh pruebas
spark/batch/ejecutar.sh integrar
spark/batch/ejecutar.sh variables
```

Sin argumentos, `spark/batch/ejecutar.sh` ejecuta los tres pasos en orden.
Si las zonas de HDFS ya existen, basta con levantar HDFS y Spark:

```bash
docker compose up -d --wait --no-deps namenode datanode spark-master spark-worker
```

Los trabajos se envían con `spark-submit` desde el contenedor
`spark-master` al clúster, con un ejecutor de 2 núcleos y 512 MiB. En este
equipo `integrar` tarda unos 3 minutos y `variables`, menos de 2. Las
pruebas usan Spark local en el mismo contenedor, con un `/raw` sintético de
dos provincias que incluye la SE53, semanas sin casos verificados y semanas
fuera del rango. El calendario se contrasta en el entorno local con
`epiweeks`:

```bash
python -m unittest discover -s spark/batch -p test_calendario.py
```

Reglas del procesamiento:

- **Semanas:** `calendario.py` implementa el calendario CDC sin
  dependencias, porque la imagen de Spark no incluye `epiweeks`; se compara
  día a día con `epiweeks` entre 2015 y 2028. Cada semana tiene un índice
  absoluto, y el rezago k toma la semana con índice − k, también a través del
  cambio de año y de la SE53.
- **Rango:** termina en 2026-SE43, la última semana con lluvia,
  temperatura, humedad y agua completas a la vez. `casos` y `clima` empiezan
  cuatro semanas antes para calcular los rezagos de 2020-SE01. Los
  argumentos `--desde` y `--hasta` permiten cambiarlo, por ejemplo
  `spark/batch/ejecutar.sh integrar --hasta 2026-SE43`.
- **Casos:** solo aportan las filas del MSP con estado `ok`. Las semanas sin
  semanal verificado quedan nulas en los casos y en sus rezagos; nunca se
  rellenan con cero ni se interpolan.
- **Agua:** `pct_agua` incluye las semanas imputadas con el último valor
  observado. La marca `agua_imputada` y el número de imágenes
  `n_imagenes_s1` están en `/processed/clima`, no en `features`.
- **Validación:** cada archivo de entrada debe coincidir con el SHA-256
  del control de su ingesta, y con los bytes cuando el control los
  registra. Se convierten todas las columnas, también las que no se usan,
  y se validan la cabecera, las provincias del catálogo, las semanas CDC,
  las fechas, las claves únicas y los rangos de valores. En `features`, la lluvia, sus rezagos, el agua, la temperatura,
  la humedad y la densidad no pueden quedar vacíos. Si algo falla, no se
  publica nada.
- **Publicación:**
  1. Cada salida se escribe en una ruta temporal.
  2. Se relee y se compara exactamente con lo calculado.
  3. En `features` se recalculan los rezagos por otra vía.
  4. `casos` y `clima` se comprueban juntas antes de reemplazar ninguna, y
     comparten un identificador de ejecución que `variables.py` exige.
  5. Solo entonces cada salida reemplaza a la anterior con dos cambios de
     nombre. Si el segundo falla se restituye la anterior, y una ejecución
     interrumpida entre ambos se repara al empezar la siguiente.

  `_control.json` registra la ejecución, la versión del código, las
  huellas de las entradas, las filas, los nulos por columna y las semanas
  con dato por año.

| Conjunto | Filas | Semanas con casos o valores nulos |
| --- | ---: | --- |
| `/processed/casos` | 8664 | dengue en 205 semanas y leptospirosis en 123 |
| `/processed/clima` | 8664 | temperatura y humedad nulas solo en las cuatro semanas de 2019 |
| `/processed/features` | 8568 | sin nulos fuera de los casos y sus rezagos |

Comprobaciones:

```bash
docker compose exec -T namenode hdfs dfs -ls /processed
docker compose exec -T namenode hdfs dfs -cat /processed/features/_control.json
```

![Figura 4. Trabajos batch completados en la interfaz del Spark master](docs/capturas/04-spark-batch.jpg)

## Canal endémico y etiquetas de brote

Con el clúster en marcha y `/processed/features` cargado en HDFS, ejecuta:

```bash
bash spark/ml/ejecutar.sh pruebas
bash spark/ml/ejecutar.sh etiquetas
docker compose exec -T namenode hdfs dfs -cat /processed/etiquetas/_control.json
```

En Windows con Git Bash, exporta `MSYS_NO_PATHCONV=1` antes de ejecutar los comandos.

El canal se calcula por provincia, enfermedad y semana epidemiológica con la
media más dos desviaciones estándar muestrales, a partir de casos observados
de 2020 a 2024. Se emplea el primer radio que reúne al menos tres años
distintos con observaciones: la misma semana, hasta una semana a cada lado
o hasta dos semanas a cada lado. Diciembre y enero son contiguos en la
ventana estacional de cada año de referencia. En años de 52 semanas, la
semana 53 se representa entre la semana 52 y la 1 para buscar vecinas.

Al etiquetar un año de 2020 a 2024, se excluyen sus observaciones de la
referencia que se usa para evaluarlo. En 2025 y 2026 se usa toda la
referencia de 2020 a 2024 y se aplica el mismo canal a ambos años.

Un conteo semanal por encima de su umbral confirma un brote. La etiqueta en
`t` vale `1` si se confirma un brote en `t+2`, `t+3` o `t+4`. Vale `0`
si se evaluaron las tres semanas y ninguna superó su umbral. Queda nula
cuando falta evidencia para ambos resultados. Las filas de entrenamiento
cuyo horizonte cruza a 2025 también quedan sin etiqueta, para que los
datos de 2025–2026 se reserven para la prueba.

La salida conserva las claves de `/processed/features` y se particiona por
`anio` y `semana_epi`. Para cada enfermedad (sufijos `_dengue` y `_lepto`)
incluye `etiqueta`, el `umbral` de la semana de la fila, el `radio` en semanas
usado para ese umbral, el número de `anios` distintos y las `observaciones`
usadas. `_control.json` registra el origen y el conteo anual de etiquetas
positivas, negativas e indeterminadas. Las columnas de umbral y cobertura
sirven para auditar las etiquetas. Las variables predictoras se toman de
`/processed/features`.

Esta salida usa el período de referencia del modelo final. Si se reserva
2024 para ajustar hiperparámetros, ese ensayo requiere recalcular el canal
con 2020–2023 y mantener los horizontes de entrenamiento dentro de ese corte.

## Entrenamiento y evaluación temporal

Con las variables y etiquetas disponibles en HDFS:

```bash
docker compose up -d --build --wait
bash spark/ml/ejecutar.sh modelos
docker compose exec -T namenode hdfs dfs -cat /models/hidrovigia/metricas.json
```

La comparación usa Random Forest y GBT de Spark MLlib para cada enfermedad.
Cada clasificador recibe la semana epidemiológica, los casos presentes y sus
rezagos, la lluvia presente y sus rezagos, temperatura, humedad, agua
estancada y densidad de población. Los casos ausentes se representan con
`-1` en el pipeline guardado. Las filas con etiqueta indeterminada quedan
fuera del ajuste y de la evaluación. Los pesos se calculan por separado en
cada entrenamiento como `n / (2 × n_clase)`.

Para el ajuste se reserva 2024 y se vuelve a etiquetar con la referencia
2020–2023. Se comparan profundidades 3 y 5 y umbrales de 0,2 a 0,8. La
selección prioriza F2, que da más peso al recall, y desempata por recall, F1 y
área bajo la curva ROC. Si el corte interno carece de alguna clase, ambos
algoritmos usan profundidad 3 y umbral 0,5. En ese caso, Random Forest es el
modelo provisional desde antes de la prueba.

Con esa configuración se entrena de nuevo con 2020–2024. Los modelos se
guardan y se recargan para predecir el período de prueba 2025–2026. `metricas.json`
registra la cobertura efectiva por enfermedad y año, el umbral, recall,
precisión, F1, F2, AUC ROC y la matriz de confusión de cada candidato.
Cualquier modelo del directorio se puede cargar con `PipelineModel.load`.
Para obtener la alerta binaria, se compara `probability[1]` con el umbral
registrado para ese modelo.

En la ejecución de referencia, las 371 filas evaluables de dengue son de
2025. Las 518 de leptospirosis incluyen 266 de 2025 y 252 de 2026. En dengue,
GBT tuvo la mayor AUC ROC y Random Forest alertó en las 371 filas. Para
leptospirosis, GBT encontró más brotes y produjo más falsas alertas al
umbral de 0,5. La [captura de métricas](docs/capturas/06-metricas-modelos.png)
recoge los resultados publicados de los cuatro modelos.

### Comparar modelos en el dashboard

Con el dashboard iniciado, abre [Modelos de IA](http://localhost:8501/#modelos).
El selector de enfermedad de la barra superior cambia la comparación nacional.
Elige AUC ROC, sensibilidad, precisión, F1 o F2 para ver ambos resultados de
prueba y la definición de la métrica. Las matrices cuentan registros de una
provincia en una semana, no personas ni episodios únicos. Los filtros de
provincia y semana solo afectan al análisis histórico del panel.

El servidor consulta `/models/hidrovigia/metricas.json` en HDFS mediante
`/api/metricas`. Tras publicar otro entrenamiento, pulsa **Actualizar métricas**.
La evaluación corresponde al informe publicado, aunque las alertas históricas
se hayan generado con otra versión. Si falta el informe, la sección avisa y
el resto del dashboard sigue disponible.

## Reproducir casos y clima en Kafka

Con `/processed/casos` y `/processed/clima` cargados en HDFS, levanta el
clúster con la imagen de Spark que incluye el cliente Kafka:

```bash
docker compose up -d --build --wait
bash kafka/productores/ejecutar.sh pruebas
bash kafka/productores/ejecutar.sh ambos --desde 2025-SE01 --hasta 2025-SE03 --pausa 1
```

Usa `casos` o `clima` en lugar de `ambos` para ejecutar un solo productor.
Sin fechas se usa todo el rango disponible de las fuentes elegidas. `--pausa`
indica los segundos entre semanas y admite `0` para reproducir sin espera
adicional. En Git Bash de Windows, exporta `MSYS_NO_PATHCONV=1` antes de ejecutar.

Cada semana se publican 24 mensajes por tópico, uno por provincia. Los
mensajes de `casos-reportados` incluyen `casos_dengue` y `casos_lepto`. Los de
`clima` incluyen `lluvia_mm`, `temp_media`, `humedad_media`, `pct_agua`,
`agua_imputada` y `n_imagenes_s1`. Ambos usan `provincia_cod`, `anio` y
`semana_epi` en el JSON y `provincia_cod` como clave de Kafka. Los faltantes
del histórico se publican como `null`. El productor espera la confirmación
de Kafka antes de enviar la siguiente semana.

Cada ejecución registra un `reproduccion_id` en la cabecera Kafka. Para
verificar la anterior, copia su identificador y conserva el mismo modo y
rango de semanas. El verificador lee los tópicos y compara el contenido y
el orden por provincia con los datos de HDFS:

```bash
bash kafka/productores/ejecutar.sh ambos --desde 2025-SE01 --hasta 2025-SE03 --verificar-id ID_IMPRESO
```

Una ejecución nueva añade eventos al tópico. Si una ejecución se interrumpe,
los mensajes ya confirmados siguen en Kafka. Para repetir un rango completo,
usa un identificador nuevo y filtra la reproducción deseada por su cabecera.
La reproducción se puede observar en [Kafka UI](http://localhost:8082/).
La [captura de Kafka](docs/capturas/05-kafka-mensajes.png) muestra ambos
tópicos durante una ejecución del histórico.

## Calcular alertas con Spark Structured Streaming

Carga el catálogo provincial en `/raw/geo`, los modelos en
`/models/hidrovigia` y publica una reproducción de casos y clima. Para
procesar sus mensajes disponibles y terminar, ejecuta:

```bash
docker compose up -d --build --wait
bash spark/streaming/ejecutar.sh pruebas
bash spark/streaming/ejecutar.sh --hasta-agotar --reproduccion-id ID_IMPRESO
bash spark/streaming/ejecutar.sh --verificar
```

En Git Bash de Windows, exporta `MSYS_NO_PATHCONV=1` primero. Sin
`--hasta-agotar`, Spark comprueba cada 15 segundos si llegaron mensajes.
El directorio por defecto es `/streaming/riesgo`. Para cambiar los modelos
o la reproducción seleccionada, usa otro `--estado` y conserva ese mismo
parámetro al verificar. Para escuchar todas las reproducciones en el mismo
flujo, omite `--reproduccion-id` al iniciar un directorio nuevo. Los eventos
de reproducciones distintas tienen claves de unión independientes.

Spark une casos y clima por identificador de reproducción, provincia y
semana CDC. Agrega la densidad del catálogo provincial y reconstruye los
rezagos exactos de las cuatro semanas anteriores. Una reproducción parcial
requiere incluir cuatro semanas de antecedentes antes de la primera semana
que quieras evaluar. Los casos faltantes siguen el tratamiento de los
modelos entrenados. La predicción requiere clima y lluvia con valores válidos.

El flujo lee la selección de `metricas.json`. Con los modelos publicados de
referencia usa GBT para dengue y Random Forest provisional para leptospirosis.
El riesgo es alto cuando la probabilidad alcanza el umbral elegido en la
validación temporal, medio desde la mitad del umbral y bajo por debajo de la
mitad. El umbral completo es el que se evaluó en la prueba. La mitad es una
regla operativa del prototipo para distinguir los dos niveles inferiores.
Un riesgo alto indica la probabilidad de superar el canal endémico propio de
la provincia, no un número elevado de casos: en provincias de baja incidencia
ese canal puede ser de uno o dos casos.

- Kafka recibe las alertas en `alertas-riesgo`, con `alerta_id` como clave.
- HDFS conserva el mismo contenido en `/streaming/riesgo/alertas` como Parquet
  por lote. Incluye reproducción, provincia, semana, fecha de inicio,
  enfermedad (`dengue` o `lepto`), probabilidad, nivel, umbral y modelo.
- El checkpoint conserva los offsets. Si falla la entrega a Kafka, el
  reintento recupera el lote guardado de HDFS. Un fallo después de enviar al
  broker y antes de registrar la confirmación puede repetir el mensaje en
  Kafka. El consumidor puede deduplicarlo por `alerta_id`.

## Dashboard de riesgo provincial

Con los datos históricos y al menos un lote del flujo de alertas en HDFS:

```bash
docker compose up -d --build --wait dashboard
```

Abre [el dashboard en localhost](http://localhost:8501/). Elige la enfermedad,
la reproducción y la semana. Selecciona una de las 24 provincias en el mapa,
el selector o el ranking. Los botones de zoom amplían la provincia elegida.
En la gráfica, elige 26, 52 o 104 semanas. La línea de casos
deja huecos cuando falta un conteo verificado, y las barras muestran lluvia
en milímetros. El ranking ordena por probabilidad de brote y deja al final las provincias
sin alerta.

«Última disponible» sigue la semana más reciente de la reproducción elegida.
El portal vuelve a consultar las alertas cada 15 segundos mientras la pestaña
está visible. Los polígonos, las series y las alertas
provienen de HDFS.

El panel lee los polígonos de `/raw/geo/limites_provincias.geojson`, las series
de `/processed/casos` y `/processed/clima`, y los lotes de
`/streaming/riesgo/alertas`. Para un flujo iniciado con otro `--estado`,
define `HIDROVIGIA_ALERTAS` con la ruta de sus alertas en `.env` y vuelve a
levantar el dashboard.

## Repetir la demo

La demo reproduce **2025-SE06 a 2025-SE12**. Las primeras cuatro semanas
aportan antecedentes. Spark calcula alertas para 2025-SE10, SE11 y SE12.
El resultado esperado son **168 mensajes en cada tópico de entrada** y
**144 alertas** para 24 provincias, tres semanas y dos enfermedades.

### Preparación desde un clúster limpio

Ejecuta los bloques desde la raíz del repositorio. En Windows usa Git Bash y
ejecuta `export MSYS_NO_PATHCONV=1` antes de los comandos de Docker.

```bash
docker compose up -d --build --wait --wait-timeout 240
```

Si ya están cargados `/processed/{casos,clima,features}`, `/raw/geo` y
`/models/hidrovigia`, pasa a [Ejecutar y verificar](#ejecutar-y-verificar).
Para una instalación nueva, coloca el paquete de datos de entrega en
`data/hidrovigia-datos-v1-handoff.tar.gz`. El histórico y los modelos se
mantienen fuera de Git. Si dispones solo de las fuentes originales, sigue
las ingestas y el [procesamiento batch](#integración-y-variables-con-spark)
de este README antes de entrenar los modelos.

Con el paquete de entrega y las cuatro rutas de destino aún sin crear:

```bash
paquete=data/hidrovigia-datos-v1-handoff.tar.gz
printf '%s  %s\n' c5faa39f885230cb2f75aeed9bb093e5ff00eaac895d72760af87b8e63e789bb "$paquete" | sha256sum -c -
```

Continúa cuando la comprobación de la huella indique `OK`:

```bash
temporal=$(docker compose exec -T namenode mktemp -d /tmp/hidrovigia-demo.XXXXXXXX)
docker compose cp "$paquete" "namenode:$temporal/paquete.tar.gz"
docker compose exec -T namenode bash -s -- "$temporal" <<'BASH'
set -euo pipefail
temporal=$1
[[ "$temporal" =~ ^/tmp/hidrovigia-demo\.[[:alnum:]]{8}$ ]]
trap 'rm -rf -- "$temporal"' EXIT
for ruta in /processed/casos /processed/clima /processed/features /raw/geo; do
  if hdfs dfs -test -e "$ruta"; then
    printf 'La ruta %s ya existe. Reutiliza los datos cargados.\n' "$ruta" >&2
    exit 1
  fi
done
tar -xzf "$temporal/paquete.tar.gz" -C "$temporal"
datos="$temporal/hidrovigia-datos-v1-handoff"
hdfs dfs -put -t 8 "$datos"/processed/{casos,clima,features} /processed/
hdfs dfs -put "$datos/raw/geo" /raw/
hdfs dfs -count /processed/{casos,clima,features} /raw/geo
BASH
```

La carga debe mostrar 363 archivos en casos, 363 en clima, 359 en variables
y tres en geografía. Después genera las etiquetas y entrena los modelos:

```bash
bash spark/ml/ejecutar.sh etiquetas
bash spark/ml/ejecutar.sh modelos
```

### Ejecutar y verificar

Usa el mismo identificador en los tres comandos. Genera uno nuevo cuando
quieras repetir el recorrido completo.

```bash
id="demo-$(date +%Y%m%d-%H%M%S)"
bash demo/ejecutar.sh iniciar "$id"
```

1. Abre el [tablero de la demo](http://localhost:8502/). Antes de publicar
   debe mostrar que aún no hay alertas. Deja también abiertas [Kafka UI](http://localhost:8082/)
   y la [interfaz de Spark](http://localhost:8080/). Spark muestra la
   aplicación `hidrovigia-alertas` al conectarse.
2. En la misma terminal ejecuta `bash demo/ejecutar.sh reproducir "$id"`.
   El productor espera 4 segundos entre semanas y muestra cuántos mensajes
   confirmó Kafka. En Kafka UI, la cabecera `reproduccion_id` identifica
   los mensajes del ensayo.
3. Selecciona «Última disponible». En cuanto Spark complete
   un lote, el mapa, el ranking y la serie aparecerán con la reproducción
   de la demo. Puedes seguir el cálculo en otra terminal con
   `docker logs -f hidrovigia-flujo-ID`, reemplazando `ID` por el identificador completo.
4. Ejecuta `bash demo/ejecutar.sh verificar "$id"` después de que termine
   el productor. El verificador contrasta ambos tópicos con HDFS, detiene
   el driver continuo de esta demo, procesa los offsets pendientes y
   comprueba las **144 alertas en HDFS y Kafka**, sin duplicados. El
   tablero de la demo queda visible para revisar el resultado.
5. Para cerrar el ensayo, ejecuta `bash demo/ejecutar.sh detener "$id"`.
   El tablero principal sigue en el puerto 8501. Los resultados del ensayo
   quedan en `/streaming/<id>/alertas` y identificados en Kafka.

Si el puerto 8502 está ocupado por otro ensayo, ciérralo con `detener` y su
identificador. Si se interrumpe una reproducción después de iniciarla,
usa un identificador nuevo para el siguiente ensayo.

**Video.** El [guion de grabación](docs/guion-video.md) propone una toma de
8 minutos y 20 segundos. Enlace de publicación pendiente.

## Créditos de los paisajes

Las ilustraciones de la portada fueron generadas con OpenAI Image Generation
para HidroVigía a partir de descripciones del río Napo (`dashboard/napo.jpg`)
y del volcán Cotopaxi (`dashboard/cotopaxi.jpg`). Son interpretaciones visuales
sintéticas. [Términos de uso de OpenAI](https://openai.com/policies/terms-of-use/).

## Generar el informe

El informe se escribe en `docs/informe.md`. Las figuras se insertan después
de su primera mención y las capturas de `docs/capturas` están recortadas a la
zona que describe cada nota. Para obtener el documento de Word editable:

```bash
python3 -m venv .venv
.venv/bin/pip install python-docx==1.2.0 pillow==13.0.0
.venv/bin/python docs/generar-informe-word.py data/informe.docx
```

`docs/generar-informe.py` produce una versión en PDF con ReportLab 5.1.3 y
requiere las fuentes Calibri de Windows. La carpeta `data/` está fuera del
control de versiones, así que el documento generado no se sube al
repositorio.

## Datos y salidas

Las fuentes son las gacetas del MSP para casos, Open-Meteo (ERA5) para
temperatura y humedad, CHIRPS v3 de UCSB para lluvia, Sentinel-1 en Earth
Engine para agua y cartografía y población de INEC o HDX.

La arquitectura local incluye las zonas HDFS `/raw`, `/processed` y
`/models`, Kafka en modo KRaft, Kafka UI y Spark.

Las salidas `/processed/casos`, `/processed/clima` y `/processed/features`
están en Parquet, particionadas por `anio` y `semana_epi`. Las variables de
cada fila usan únicamente información de esa semana y de semanas
anteriores, nunca de semanas posteriores. El esquema está en el
[diccionario de datos](docs/diccionario-datos.md).

El modelado y el flujo agregan estas salidas:

| Ruta o tópico | Contenido |
| --- | --- |
| `/processed/etiquetas` | Canal endémico, umbral y etiqueta de brote por enfermedad, provincia y semana |
| `/models/hidrovigia` | Random Forest y GBT por enfermedad y `metricas.json` con la validación y la prueba |
| `/streaming/riesgo/alertas` | Alertas de la reproducción completa en Parquet, consultadas por el dashboard |
| `/streaming/<id>/alertas` | Alertas de cada demo, separadas por identificador |
| `casos-reportados`, `clima` | Reproducción semanal de casos y clima en JSON |
| `alertas-riesgo` | Provincia, semana, probabilidad y nivel de riesgo, con `alerta_id` como clave |

Una reproducción completa envía 361 semanas (8664 mensajes por tópico) y
produce 17 136 alertas: 357 semanas evaluables, 24 provincias y dos
enfermedades.

Cada ingesta y cada trabajo de Spark tiene su comando documentado en las
secciones anteriores.

## Referencias de configuración

- [Instalación de la API de Python de Earth Engine](https://developers.google.com/earth-engine/guides/python_install)
- [Autenticación e inicialización de Earth Engine](https://developers.google.com/earth-engine/guides/auth)
- [earthengine-api 1.7.56 en PyPI](https://pypi.org/project/earthengine-api/1.7.56/)
- [API histórica de Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api)
- [CHIRPS v3: datos diarios y método de desagregación](https://data.chc.ucsb.edu/products/CHIRPS/v3.0/daily/final/readme.txt)
- Funk, C., Peterson, P., Harrison, L., et al. (2026). The Climate Hazards Center Infrared Precipitation with Stations, Version 3. *Scientific Data, 13*, 718. https://doi.org/10.1038/s41597-026-07096-4
- [Sentinel-1 GRD en el catálogo de Earth Engine](https://developers.google.com/earth-engine/datasets/catalog/COPERNICUS_S1_GRD)
- [UN-SPIDER: práctica recomendada para mapear inundaciones con Sentinel-1 en Earth Engine](https://www.un-spider.org/advisory-support/recommended-practices/recommended-practice-google-earth-engine-flood-mapping)
- Pekel, J.-F., Cottam, A., Gorelick, N., & Belward, A. S. (2016). High-resolution mapping of global surface water and its long-term changes. *Nature, 540*(7633), 418–422. https://doi.org/10.1038/nature20584
- Lehner, B., Verdin, K., & Jarvis, A. (2008). New global hydrography derived from spaceborne elevation data. *Eos, Transactions American Geophysical Union, 89*(10), 93–94. https://doi.org/10.1029/2008EO100001
- Hersbach, H., Bell, B., Berrisford, P., et al. (2020). The ERA5 global reanalysis. *Quarterly Journal of the Royal Meteorological Society, 146*(730), 1999–2049. https://doi.org/10.1002/qj.3803
