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
acceso a Earth Engine. La ingesta geográfica genera el catálogo de las 24
provincias, sus límites y la densidad de población, con carga verificada en
HDFS. También está disponible la descarga e inventario de gacetas del MSP.
La extracción de casos, las ingestas ambientales y el procesamiento
integrado están pendientes de implementación.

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
