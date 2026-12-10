# Alerta temprana de brotes de dengue y leptospirosis después de inundaciones en Ecuador

## Introducción

El dengue y la leptospirosis son enfermedades sensibles al clima que, en la
costa del Ecuador, comparten un detonante: el exceso de agua. Las lluvias
intensas y las inundaciones crean criaderos para *Aedes aegypti*, el
mosquito que transmite el dengue, y exponen a las personas a agua y suelo
contaminados con la orina de animales infectados por *Leptospira* (Lau et
al., 2010). La leptospirosis causa alrededor de 1,03 millones de casos y
58 900 muertes al año en el mundo, y la región andina y la América Latina
tropical están entre las zonas de mayor carga (Costa et al., 2015). En el
Ecuador, sus hospitalizaciones entre 2000 y 2020 se concentraron en la costa
central y norte y en la Amazonía sur, con picos en las estaciones lluviosas
(Calvopiña et al., 2022).

El periodo de estudio incluye un episodio de El Niño. El Centro de
Predicción Climática de los Estados Unidos declaró sus condiciones el 8 de
junio de 2023 (Climate Prediction Center, 2023) y la Organización
Meteorológica Mundial, el 4 de julio (World Meteorological Organization
[WMO], 2023). En la segunda mitad de 2023, el fenómeno contribuyó a lluvias
intensas e inundaciones en las costas del Ecuador y del Perú (WMO, 2024).
En el mismo periodo, el dengue alcanzó cifras récord: hasta la semana
epidemiológica 36 de 2024, las Américas sumaban 11,7 millones de casos, 2,5
veces los de todo 2023, y el Ecuador, 51 008 casos y 59 muertes, un 170 %
más que en las mismas semanas de 2023 (Pan American Health Organization,
2024).

Para actuar a tiempo, la vigilancia necesita anticipación. Eliminar
criaderos, fumigar, preparar los servicios de salud y advertir a la
población lleva días o semanas, pero los casos notificados solo muestran un
brote cuando ya está en curso. Los sistemas de alerta temprana combinan la
vigilancia con indicadores climáticos para anticipar los brotes
(Hussain-Alkhateeb et al., 2018; Lowe et al., 2017). Un horizonte de dos a
cuatro semanas es coherente con la incubación de la leptospirosis, que va de
3 días a un mes (Haake y Levett, 2015), y con el máximo de ingresos
hospitalarios observado en Manila dos semanas después de las lluvias
(Matsushita et al., 2018).

Este trabajo construye un sistema de procesamiento masivo de datos que
estima, para cada una de las 24 provincias del Ecuador y cada semana
epidemiológica, el riesgo de brote de dengue y de leptospirosis con dos a
cuatro semanas de anticipación, y que ordena las provincias según la
prioridad de intervención. El sistema integra los casos semanales
publicados por el Ministerio de Salud Pública (MSP), la lluvia estimada por
satélite, la temperatura y la humedad de un reanálisis, el agua estancada
detectada con el radar de Sentinel-1 y la densidad de población, sobre una
arquitectura de HDFS, Kafka y Spark desplegada con Docker. El entrenamiento
usa los años 2020 a 2024, que incluyen El Niño de 2023–2024, y la prueba,
2025 y 2026. Las secciones siguientes presentan los fundamentos del sistema
y su metodología: arquitectura, fuentes, integración de los datos y sus
limitaciones.

## Marco teórico

### Clima, agua y transmisión

La transmisión del dengue depende del ciclo de *Ae. aegypti*. La
temperatura acelera el desarrollo del mosquito y del virus solo dentro de un
rango: según modelos mecanicistas, la transmisión alcanza su máximo cerca de
29 °C y se anula por debajo de unos 18 °C y por encima de unos 35 °C
(Mordecai et al., 2017). Ese rango ayuda a entender por qué el dengue es
poco frecuente en la sierra. El efecto de la lluvia aparece con retraso. En
la provincia de El Oro, la razón de morbilidad estandarizada mensual del
dengue se asoció con las anomalías de lluvia del mes anterior, la
temperatura mínima de dos meses antes y el índice oceánico de El Niño de
tres meses antes (Stewart-Ibarra y Lowe, 2013). En Brasil, el riesgo
aumentó de cero a tres meses después de condiciones extremadamente húmedas
y de tres a cinco meses después de las sequías, sobre todo en las zonas muy
urbanizadas y en las que sufren con más frecuencia cortes del suministro de
agua (Lowe et al., 2021).

La leptospirosis se transmite por contacto con agua o suelo contaminados.
Las inundaciones y las lluvias intensas se han asociado con numerosos
brotes (Lau et al., 2010) y son factores de riesgo especialmente
importantes en los países con menos recursos (Mwachui et al., 2015). En un
metaanálisis de 14 estudios observacionales, el contacto con agua de
inundación se asoció con la leptospirosis, con una razón de momios
combinada de 2,19 (Naing et al., 2019). En Manila, los ingresos semanales
por leptospirosis alcanzaron su máximo dos semanas después de la lluvia, y
parte de ese efecto se explicó por las inundaciones (Matsushita et al.,
2018).

Estos retrasos justifican dos decisiones del diseño: incluir como variables
la lluvia y los casos de una a cuatro semanas antes, y medir directamente
el agua en superficie, el mecanismo intermedio entre la lluvia y la
exposición.

### Sistemas de alerta temprana y canal endémico

Los modelos epidemiológicos del dengue son numerosos, pero su uso como
sistemas de alerta temprana ha sido limitado: muchos no consideraban bien
la dimensión espacial y temporal y se aplicaban solo a escala local (Racloz
et al., 2012). El sistema de alerta temprana y respuesta EWARS usa
indicadores de brote y de alarma para construir modelos que predicen brotes
por distrito, y se ha probado en 30 distritos de Brasil, Malasia y México
(Hussain-Alkhateeb et al., 2018). En el Ecuador, un modelo iniciado con la
información disponible al 1 de enero de 2016, con pronósticos de lluvia,
temperatura mínima y El Niño, pronosticó correctamente un pico temprano de
dengue en Machala, en marzo, con un 90 % de probabilidad de superar la media
de los cinco años anteriores (Lowe et al., 2017).

Para hablar de brote hace falta definir qué incidencia es inesperada. Un
recurso habitual de la vigilancia es el canal o corredor endémico: una
banda de valores esperados para cada semana, calculada con los años
anteriores, por encima de la cual la incidencia se considera epidémica.
Bortman (1999) describe cómo construirlo en una hoja de cálculo con la media
geométrica de las tasas históricas y su intervalo de confianza. El enfoque
requiere varios años de datos comparables para cada provincia y semana.

### Observación de la Tierra

La misión Sentinel-1 del programa Copernicus lleva un radar de apertura
sintética (SAR) en banda C (Torres et al., 2012). Como emite su propia señal
de microondas, toma imágenes de día y de noche y con cualquier tiempo; sobre
tierra adquiere en polarizaciones VV y VH, y cada satélite repite su órbita
cada 12 días, o cada 6 con dos satélites (European Space Agency [ESA],
s. f.-b). La constelación cambió durante el periodo de estudio: Sentinel-1B
dejó de funcionar tras una anomalía el 23 de diciembre de 2021 (ESA, 2022),
y Sentinel-1C, lanzado el 5 de diciembre de 2024, devolvió la misión a dos
satélites junto con Sentinel-1A (ESA, 2024).

El agua abierta y en calma devuelve poca retrodispersión, por lo que aparece
oscura frente a la tierra que la rodea (ESA, s. f.-a). La cartografía de
inundaciones aprovecha ese contraste con umbrales sobre una imagen (Twele et
al., 2016) o comparando imágenes de antes y después del evento para separar
el agua nueva de la habitual (Clement et al., 2018). La práctica
recomendada de UN-SPIDER (s. f.) aplica esa comparación en Google Earth
Engine, una plataforma en la nube que reúne un catálogo de datos de
observación de la Tierra con la capacidad de cómputo necesaria para
analizarlos a escala planetaria (Gorelick et al., 2017). La guía divide la
imagen posterior entre la anterior, preferentemente en VH, marca como agua
nueva los cocientes mayores que 1,25 y elimina el agua permanente, las
pendientes pronunciadas y los píxeles aislados. Para ello usa dos capas:
JRC Global Surface Water, que registra a 30 m, a partir de imágenes
Landsat, en cuántos meses hay agua en cada lugar (Pekel et al., 2016), y
HydroSHEDS, derivada de los datos de elevación de la misión SRTM (Lehner et
al., 2008).

La lluvia y las variables meteorológicas provienen de productos en malla.
CHIRPS combina estimaciones infrarrojas de la duración de las nubes frías
con datos de estaciones, en una malla de 0,05° desde 1981 (Funk et al.,
2015). Su versión 3 incorpora más estaciones, corrige la subcaptación de los
pluviómetros y reproduce mejor la media y la variabilidad observadas (Funk
et al., 2026). ERA5 es el reanálisis del Servicio de Cambio Climático de
Copernicus, producido por el Centro Europeo de Previsiones Meteorológicas a
Plazo Medio, con datos horarios y una resolución nativa de unos 31 km
(Hersbach et al., 2020).

### Procesamiento masivo de datos

El sistema de archivos distribuido de Hadoop (HDFS) guarda de forma fiable
conjuntos de datos muy grandes repartidos en muchos servidores y los entrega
a las aplicaciones con un gran ancho de banda; un NameNode mantiene el
espacio de nombres y los DataNodes guardan los bloques (Shvachko et al.,
2010). Spark representa los datos como colecciones distribuidas que pueden
mantenerse en memoria y reconstruirse a partir de su linaje si falla un
nodo (Zaharia et al., 2012), y ofrece un mismo motor para el procesamiento
por lotes, los flujos continuos, las consultas interactivas y el
aprendizaje automático (Zaharia et al., 2016). Su interfaz de DataFrames
expresa las transformaciones en forma relacional, y el optimizador Catalyst
las planifica (Armbrust et al., 2015).

Kafka es un sistema de mensajería distribuido para recoger y entregar
grandes volúmenes de registros con baja latencia (Kreps et al., 2011). Los
productores publican mensajes en tópicos y los consumidores los leen a su
propio ritmo, lo que permite reproducir datos históricos como si llegaran
en tiempo real. Parquet es un formato de archivo abierto orientado a
columnas, con compresión y codificación eficientes (Apache Software
Foundation, s. f.). Docker empaqueta cada aplicación con sus dependencias en
contenedores portables (Merkel, 2014), de modo que un clúster completo
puede reproducirse en otro equipo a partir de un archivo de configuración.

## Metodología

### Arquitectura del sistema

El sistema se despliega en un clúster local definido con Docker Compose y
dimensionado para un computador portátil (Figura 1). Programas de ingesta
en Python descargan y validan las fuentes, las agregan por provincia y
semana y las cargan en la zona `/raw` de HDFS. Dos trabajos de Spark
integran esas tablas y publican en `/processed` los conjuntos de casos,
clima y variables. Kafka queda desplegado con los tópicos
`casos-reportados`, `clima` y `alertas-riesgo`, previstos para reproducir
los datos semana a semana y publicar las alertas del componente en tiempo
real.

**Figura 1**

*Arquitectura del sistema de alerta temprana*

![Diagrama de la arquitectura: fuentes, ingesta en Python, HDFS, Spark, Kafka y tablero](figuras/arquitectura.png)

*Nota.* Elaboración propia. Las líneas continuas indican flujos
implementados; las discontinuas, componentes o flujos previstos.

La Tabla 1 resume los servicios. Un contenedor de inicio crea las zonas
`/raw`, `/processed` y `/models` y los tres tópicos, sin duplicar nada si se
repite; los volúmenes de Docker conservan los datos cuando se recrean los
contenedores. Las imágenes están fijadas por versión y huella SHA-256, y los
puertos solo se publican en la interfaz local del equipo. Un script de
comprobación verifica la lectura y escritura en HDFS, la producción y el
consumo en Kafka, la ejecución distribuida de Spark y la escritura de
Parquet. El despliegue se probó en un equipo ARM64 (Figuras 2 y 3).

**Tabla 1**

*Servicios del clúster local*

| Servicio | Versión | Función | Memoria máxima |
| --- | --- | --- | --- |
| HDFS NameNode y DataNode | Hadoop 3.5.0 | Almacenamiento de `/raw`, `/processed` y `/models` | 640 y 512 MiB |
| Kafka | 4.1.2 en modo KRaft, sin ZooKeeper | Mensajería de casos, clima y alertas | 1024 MiB |
| Kafka UI | Kafbat UI 1.5.1 | Inspección de tópicos y mensajes | 512 MiB |
| Spark master y worker | 3.5.10 con Java 17 y Python 3 | Procesamiento distribuido | 1280 y 2048 MiB |
| Inicio | Hadoop 3.5.0 y herramientas de Kafka 4.1.2 | Creación de zonas y tópicos | 512 MiB, temporal |

*Nota.* Los límites de los servicios permanentes suman 6016 MiB. El worker
ofrece 2 núcleos y 1024 MiB a los ejecutores de Spark.

**Figura 2**

*Servicios del clúster en ejecución en Docker Desktop*

![Contenedores del clúster en Docker Desktop](capturas/01-docker-cluster.jpg)

*Nota.* Captura propia del despliegue local.

**Figura 3**

*Zonas de HDFS en la interfaz web del NameNode*

![Directorios /raw, /processed y /models en la interfaz del NameNode](capturas/02-hdfs-directorios.jpg)

*Nota.* Captura propia de la interfaz de HDFS en `localhost:9870`.

### Unidad de análisis y fuentes

La unidad de análisis es la provincia por semana epidemiológica, para las
24 provincias del Ecuador. Las semanas siguen el calendario de los Centros
para el Control y la Prevención de Enfermedades, el mismo de las gacetas del
MSP: van de domingo a sábado y la semana 1 es la primera con al menos
cuatro días del año (Centers for Disease Control and Prevention, s. f.); en
el periodo, 2020 y 2025 tienen 53 semanas. La ingesta las calcula con la
biblioteca `epiweeks`, y Spark, con una implementación propia contrastada
día a día con ella entre 2015 y 2028. El periodo integrado va de 2020-SE01 a
2026-SE43, es decir, 357 semanas y 8568 provincia-semanas; 2026-SE43, del 25
al 31 de octubre de 2026, es la última semana con lluvia, temperatura,
humedad y agua completas a la vez.

La Tabla 2 resume las fuentes. Cada ingesta tiene un comando documentado,
puede reanudarse si se interrumpe y guarda los originales con un control de
huellas SHA-256. Tras cargar en HDFS, relee lo cargado y compara bytes y
huellas.

**Tabla 2**

*Fuentes de datos, resolución y corte*

| Fuente | Variable | Resolución | Periodo o corte |
| --- | --- | --- | --- |
| Gacetas epidemiológicas del MSP | Casos semanales de dengue y de leptospirosis | Provincia y semana | Descarga del 9 de diciembre de 2026; cobertura parcial (Tabla 3) |
| CHIRPS v3.0, producto final diario (UCSB) | Precipitación | 0,05° | 1 de diciembre de 2019 a 31 de octubre de 2026 |
| ERA5 mediante Open-Meteo | Temperatura media y humedad relativa media diarias a 2 m | 0,25° | 29 de diciembre de 2019 a 2 de diciembre de 2026 |
| Sentinel-1 GRD en Google Earth Engine | Retrodispersión VH, convertida en porcentaje de agua nueva | Malla de unos 100 m, agregada por semana | 1 de diciembre de 2019 a 5 de diciembre de 2026 |
| COD-AB de Ecuador (OCHA, HDX) | Límites provinciales | Polígonos, edición de 2017 | Válidos desde el 24 de julio de 2019 |
| Proyecciones del INEC, revisión 2012 | Población provincial de 2020 | Provincia | Proyección fija |

*Nota.* Elaboración propia a partir de los documentos de corte del
repositorio.

**Casos.** El MSP publica gacetas semanales en PDF: las de enfermedades
transmitidas por vectores incluyen el dengue, y las de eventos zoonóticos,
la leptospirosis. Se siguieron los enlaces de los índices oficiales de 2020
a 2026: 671 direcciones y 666 PDF únicos. La extracción lee la geometría de
las palabras con pdfplumber, toma el periodo de la cabecera de la
enfermedad y lo contrasta con el índice, verifica las unidades de cada
grupo de columnas para no confundir casos con tasas, normaliza los nombres
de provincia y exige que la suma provincial coincida con el total nacional
de la tabla. Una tabla acumulada se convierte en semanal por diferencia con
la semana consecutiva del mismo año, y las revisiones negativas y las
versiones contradictorias se excluyen. Se aceptaron 328 documentos; los
demás tenían un formato de tabla no soportado (97), no superaron las
validaciones (180), solo publicaban tasas (60) o declaraban un periodo
distinto del índice (1). Una semana solo cuenta si las 24 provincias tienen
un conteo verificado (Tabla 3); las demás quedan ausentes, nunca en cero.
Las cifras son preliminares.

**Tabla 3**

*Semanas con conteos provinciales verificados por año*

| Año | Dengue | Leptospirosis |
| --- | ---: | ---: |
| 2020 | 47 | 0 |
| 2021 | 30 | 11 |
| 2022 | 29 | 2 |
| 2023 | 32 | 36 |
| 2024 | 48 | 36 |
| 2025 | 19 | 24 |
| 2026 | 0 | 14 |
| Total | 205 | 123 |

*Nota.* Semanas con las 24 provincias verificadas, en el periodo integrado
hasta 2026-SE43. La última semana con dengue es 2025-SE22, y la última con
leptospirosis, 2026-SE28.

**Lluvia.** Se usa el producto final diario de CHIRPS 3.0 (Funk et al.,
2026), descargado de la Universidad de California en Santa Bárbara y no de
la copia de Earth Engine, que se actualiza con retraso. De cada archivo
diario solo se leen las franjas que cubren el Ecuador. El valor provincial
es la media de los píxeles ponderada por el área geodésica de su
intersección con la provincia (8844 píxeles en total), y el semanal, la suma
de los siete días.

**Temperatura y humedad.** Se usan las medias diarias a 2 m del reanálisis
ERA5 (Hersbach et al., 2020), consultadas en la interfaz histórica de
Open-Meteo (Zippenfenig, 2024) con el modelo `era5` explícito, en lugar de
la combinación de modelos que la interfaz usa por defecto (Open-Meteo,
s. f.). Se consultan los centros de las 432 celdas de 0,25° (unos 28 km de
lado en el ecuador) que tocan alguna provincia, sin reescalado por altitud,
con días civiles locales: UTC−5 en el continente y UTC−6 en Galápagos. El
valor provincial es la media de las celdas ponderada por el área de
intersección, y el semanal, la media de los siete días.

**Agua estancada.** Se usan imágenes Sentinel-1 GRD en polarización VH,
procesadas en Google Earth Engine en una malla de unos 100 m para ajustarse
a la cuota de cómputo, de 150 EECU-hora al mes; el cálculo completo consume
unas 67. El método adapta la práctica de UN-SPIDER (s. f.) a una serie
semanal:

1. La referencia de cada imagen es la mediana de la misma órbita relativa y
   pasada en el año calendario anterior más reciente con al menos 10
   imágenes.
2. Es agua nueva un píxel más oscuro que su referencia cuyo cociente de
   retrodispersión, ambas en decibelios, supera 1,25.
3. Se excluyen el agua con estacionalidad de 10 meses o más en la versión
   1.4 de JRC Global Surface Water, las pendientes de 5° o más de
   HydroSHEDS y las manchas de menos de 8 píxeles conectados. Son umbrales
   propios: la guía usa pendientes de más del 5 %, agua presente más de 10
   meses y ocho vecinos conectados o menos.
4. En cada semana, un píxel es agua si lo es en alguna imagen, y está
   observado si alguna imagen con referencia lo cubre. `pct_agua` es el
   área con agua dividida por el área observada, en porcentaje.
5. Si se observa menos del 50 % de la provincia, se repite el último valor
   observado y la semana queda marcada como imputada.

En el periodo integrado hay 960 provincia-semanas imputadas; la mayoría
(674) se concentra entre 2022 y 2024, cuando solo operó un satélite y la
revisita fue de unos 12 días. La Figura 4 muestra el agua detectada en Los
Ríos y Guayas en una semana de marzo de 2023.

**Figura 4**

*Agua nueva detectada con Sentinel-1 en Los Ríos y Guayas, semana del 12 al 18 de marzo de 2023*

![Mapa de Earth Engine con agua nueva en azul y límites provinciales en amarillo](capturas/03-earth-engine-agua.jpg)

*Nota.* Captura propia del editor de código de Google Earth Engine,
recortada al panel del mapa; 20 imágenes en la semana. Contiene datos
modificados de Copernicus Sentinel (2022–2023).

**Cartografía y población.** Los límites provinciales provienen de la capa
COD-AB de Ecuador publicada por OCHA en HDX (OCHA Field Information Services
Section, s. f.), en su edición de 2017, válida desde 2019 y fija para todo
el periodo. La población es la proyección provincial de 2020 del INEC,
revisión 2012 (Instituto Nacional de Estadística y Censos, s. f.). Las 24
provincias suman 17 468 736 habitantes; los 41 907 de las zonas no
delimitadas no se reasignan. La densidad es la población dividida por el
área geodésica WGS84 de cada provincia, en habitantes por km².

### Integración y construcción de variables

Dos trabajos de PySpark, escritos con la interfaz de DataFrames, se
ejecutan en el clúster. El primero, `integrar.py`, lee las seis tablas de
`/raw`, comprueba que cada archivo coincide con la huella registrada por su
ingesta y valida cabeceras, tipos, provincias, semanas CDC, claves únicas,
fechas y rangos antes de publicar nada. Después cruza todo sobre una
rejilla completa de provincia por semana, de 2019-SE49 a 2026-SE43, y
publica `/processed/casos` y `/processed/clima`; las cuatro semanas de 2019
sirven de antecedentes para los rezagos. El segundo, `variables.py`,
construye `/processed/features`, el conjunto de modelado (Tabla 4).

**Tabla 4**

*Variables de `/processed/features`*

| Variable | Unidad | Descripción |
| --- | --- | --- |
| `casos_dengue`, `casos_lepto` | casos | Casos de la semana; nulos si la semana no está verificada |
| `casos_dengue_lag1` a `lag4`, `casos_lepto_lag1` a `lag4` | casos | Casos de 1 a 4 semanas antes |
| `lluvia_mm` | mm | Lluvia acumulada en la semana |
| `lluvia_lag1` a `lluvia_lag4` | mm | Lluvia de 1 a 4 semanas antes |
| `pct_agua` | % | Porcentaje del área observada con agua nueva, incluidas las semanas imputadas |
| `temp_media` | °C | Temperatura media semanal |
| `humedad_media` | % | Humedad relativa media semanal |
| `densidad_pob` | hab/km² | Densidad de población |

*Nota.* Cada fila se identifica por `provincia_cod`, `provincia`, `anio` y
`semana_epi`. El esquema completo está en el diccionario de datos del
repositorio.

Cada semana recibe un índice absoluto, y el rezago k toma exactamente la
semana con índice menor en k; así, los rezagos cruzan bien el cambio de año
y la semana 53. Ninguna variable usa información posterior a su semana: los
rezagos llegan hasta cuatro semanas atrás, y un valor imputado de agua
puede repetir una observación de hasta diez semanas antes. Los casos de las
semanas sin conteo verificado, y los rezagos que apuntan a ellas, quedan
nulos; no se rellenan con cero ni se interpolan. En cambio, lluvia,
temperatura, humedad, agua y densidad deben estar completas en todo el
periodo, o el trabajo se detiene.

Las salidas se escriben en Parquet, particionadas por año y semana,
primero en una ruta temporal. Allí se releen y se comparan exactamente con
lo calculado; en `features`, además, los rezagos se recalculan por un
segundo método. Solo entonces reemplazan a la generación anterior. En el
clúster local, los dos trabajos tardaron 2,4 y 1,3 minutos (Figura 5).

**Figura 5**

*Trabajos batch completados en la interfaz del Spark master*

![Interfaz del Spark master con las aplicaciones hidrovigia-integrar e hidrovigia-variables finalizadas](capturas/04-spark-batch.jpg)

*Nota.* Captura propia de la interfaz de Spark en `localhost:8080`, con dos
ejecuciones completas de cada trabajo.

Cada paso se ejecuta con un comando documentado en el README del
repositorio, y la fecha de corte de cada fuente queda en documentos
versionados. El código cuenta con 188 pruebas automáticas con datos
sintéticos: 159 de la ingesta, 25 de Spark y 4 del calendario. Las de Spark
cubren, entre otros casos, la semana 53, las semanas sin casos
verificados, los valores fuera de rango y los fallos durante la
publicación.

### Limitaciones de los datos

La cobertura del MSP es parcial y preliminar. No hay conteos semanales
verificados de dengue en 2026 ni de leptospirosis en 2020, y el periodo de
prueba de dengue termina en 2025-SE22. Una semana ausente no indica
ausencia de casos, y un formato no soportado no prueba que el PDF carezca
de cifras.

El agua detectada por radar puede incluir arrozales inundados, camaroneras
y salinas, como los de Los Ríos y Guayas, y suelo desnudo seco, que aumenta
en la época seca de Santa Elena. Además, al unir las imágenes de cada
semana, el porcentaje tiende a crecer con el número de imágenes, que cambió
con la constelación (ESA, 2022, 2024). El área observada también incluye
zonas excluidas por las máscaras, lo que diluye el porcentaje.

ERA5 describe celdas de 0,25° sin corrección por altitud, de modo que, en
la sierra, su valor puede diferir del de los centros poblados. Por último,
los promedios provinciales ocultan la heterogeneidad local, y la densidad
usa una proyección fija de 2020.

## Referencias

Apache Software Foundation. (s. f.). *Overview*. Apache Parquet. Recuperado el 9 de diciembre de 2026, de https://parquet.apache.org/docs/overview/

Armbrust, M., Xin, R. S., Lian, C., Huai, Y., Liu, D., Bradley, J. K., Meng, X., Kaftan, T., Franklin, M. J., Ghodsi, A., y Zaharia, M. (2015). Spark SQL: Relational data processing in Spark. En *Proceedings of the 2015 ACM SIGMOD International Conference on Management of Data* (pp. 1383–1394). ACM. https://doi.org/10.1145/2723372.2742797

Bortman, M. (1999). Elaboración de corredores o canales endémicos mediante planillas de cálculo. *Revista Panamericana de Salud Pública, 5*(1), 1–8. https://doi.org/10.1590/S1020-49891999000100001

Calvopiña, M., Vásconez, E., Coral-Almeida, M., Romero-Alvarez, D., Garcia-Bereguiain, M. A., y Orlando, A. (2022). Leptospirosis: Morbidity, mortality, and spatial distribution of hospitalized cases in Ecuador. A nationwide study 2000-2020. *PLOS Neglected Tropical Diseases, 16*(5), Artículo e0010430. https://doi.org/10.1371/journal.pntd.0010430

Centers for Disease Control and Prevention. (s. f.). *MMWR weeks* [Hoja informativa]. https://ndc.services.cdc.gov/wp-content/uploads/MMWR_Week_overview.pdf

Clement, M. A., Kilsby, C. G., y Moore, P. (2018). Multi-temporal synthetic aperture radar flood mapping using change detection. *Journal of Flood Risk Management, 11*(2), 152–168. https://doi.org/10.1111/jfr3.12303

Climate Prediction Center. (2023, 8 de junio). *El Niño/Southern Oscillation (ENSO) diagnostic discussion*. National Oceanic and Atmospheric Administration. https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso_disc_jun2023/ensodisc.shtml

Costa, F., Hagan, J. E., Calcagno, J., Kane, M., Torgerson, P., Martinez-Silveira, M. S., Stein, C., Abela-Ridder, B., y Ko, A. I. (2015). Global morbidity and mortality of leptospirosis: A systematic review. *PLOS Neglected Tropical Diseases, 9*(9), Artículo e0003898. https://doi.org/10.1371/journal.pntd.0003898

European Space Agency. (s. f.-a). *S1 applications*. SentiWiki. Recuperado el 9 de diciembre de 2026, de https://sentiwiki.copernicus.eu/web/s1-applications

European Space Agency. (s. f.-b). *S1 mission*. SentiWiki. Recuperado el 9 de diciembre de 2026, de https://sentiwiki.copernicus.eu/web/s1-mission

European Space Agency. (2022, 3 de agosto). *Mission ends for Copernicus Sentinel-1B satellite*. https://www.esa.int/Applications/Observing_the_Earth/Copernicus/Sentinel-1/Mission_ends_for_Copernicus_Sentinel-1B_satellite

European Space Agency. (2024, 5 de diciembre). *Double win for Europe: Sentinel-1C and Vega-C take to the skies*. https://esa.int/Applications/Observing_the_Earth/Copernicus/Sentinel-1/Double_win_for_Europe_Sentinel-1C_and_Vega-C_take_to_the_skies

Funk, C., Peterson, P., Harrison, L., Saldivar, R., Landsfeld, M., Pedreros, D., Shukla, S., Fink, A. H., Davenport, F., Peterson, S., Turner, W., Sonnier, A., Budde, M., Tabor, K., Verdin, J., Hauzaree, D., Naim, M., Alaso, D., y Husak, G. (2026). The Climate Hazards Center Infrared Precipitation with Stations, version 3. *Scientific Data, 13*, Artículo 718. https://doi.org/10.1038/s41597-026-07096-4

Funk, C., Peterson, P., Landsfeld, M., Pedreros, D., Verdin, J., Shukla, S., Husak, G., Rowland, J., Harrison, L., Hoell, A., y Michaelsen, J. (2015). The climate hazards infrared precipitation with stations—a new environmental record for monitoring extremes. *Scientific Data, 2*, Artículo 150066. https://doi.org/10.1038/sdata.2015.66

Gorelick, N., Hancher, M., Dixon, M., Ilyushchenko, S., Thau, D., y Moore, R. (2017). Google Earth Engine: Planetary-scale geospatial analysis for everyone. *Remote Sensing of Environment, 202*, 18–27. https://doi.org/10.1016/j.rse.2017.06.031

Haake, D. A., y Levett, P. N. (2015). Leptospirosis in humans. En B. Adler (Ed.), *Leptospira and leptospirosis* (pp. 65–97). Springer. https://doi.org/10.1007/978-3-662-45059-8_5

Hersbach, H., Bell, B., Berrisford, P., Hirahara, S., Horányi, A., Muñoz-Sabater, J., Nicolas, J., Peubey, C., Radu, R., Schepers, D., Simmons, A., Soci, C., Abdalla, S., Abellan, X., Balsamo, G., Bechtold, P., Biavati, G., Bidlot, J., Bonavita, M., … Thépaut, J.-N. (2020). The ERA5 global reanalysis. *Quarterly Journal of the Royal Meteorological Society, 146*(730), 1999–2049. https://doi.org/10.1002/qj.3803

Hussain-Alkhateeb, L., Kroeger, A., Olliaro, P., Rocklöv, J., Sewe, M. O., Tejeda, G., Benitez, D., Gill, B., Hakim, S. L., Gomes Carvalho, R., Bowman, L., y Petzold, M. (2018). Early warning and response system (EWARS) for dengue outbreaks: Recent advancements towards widespread applications in critical settings. *PLOS ONE, 13*(5), Artículo e0196811. https://doi.org/10.1371/journal.pone.0196811

Instituto Nacional de Estadística y Censos. (s. f.). *Estimaciones y proyecciones de población, revisión 2012* [Conjunto de datos]. Recuperado el 9 de diciembre de 2026, de https://www.ecuadorencifras.gob.ec/proyecciones-poblacionales-2010-2020/

Kreps, J., Narkhede, N., y Rao, J. (2011, 12 de junio). *Kafka: A distributed messaging system for log processing* [Presentación de artículo]. NetDB'11, Atenas, Grecia.

Lau, C. L., Smythe, L. D., Craig, S. B., y Weinstein, P. (2010). Climate change, flooding, urbanisation and leptospirosis: Fuelling the fire? *Transactions of the Royal Society of Tropical Medicine and Hygiene, 104*(10), 631–638. https://doi.org/10.1016/j.trstmh.2010.07.002

Lehner, B., Verdin, K., y Jarvis, A. (2008). New global hydrography derived from spaceborne elevation data. *Eos, Transactions American Geophysical Union, 89*(10), 93–94. https://doi.org/10.1029/2008EO100001

Lowe, R., Lee, S. A., O'Reilly, K. M., Brady, O. J., Bastos, L., Carrasco-Escobar, G., de Castro Catão, R., Colón-González, F. J., Barcellos, C., Carvalho, M. S., Blangiardo, M., Rue, H., y Gasparrini, A. (2021). Combined effects of hydrometeorological hazards and urbanisation on dengue risk in Brazil: A spatiotemporal modelling study. *The Lancet Planetary Health, 5*(4), e209–e219. https://doi.org/10.1016/S2542-5196(20)30292-8

Lowe, R., Stewart-Ibarra, A. M., Petrova, D., García-Díez, M., Borbor-Cordova, M. J., Mejía, R., Regato, M., y Rodó, X. (2017). Climate services for health: Predicting the evolution of the 2016 dengue season in Machala, Ecuador. *The Lancet Planetary Health, 1*(4), e142–e151. https://doi.org/10.1016/S2542-5196(17)30064-5

Matsushita, N., Ng, C. F. S., Kim, Y., Suzuki, M., Saito, N., Ariyoshi, K., Salva, E. P., Dimaano, E. M., Villarama, J. B., Go, W. S., y Hashizume, M. (2018). The non-linear and lagged short-term relationship between rainfall and leptospirosis and the intermediate role of floods in the Philippines. *PLOS Neglected Tropical Diseases, 12*(4), Artículo e0006331. https://doi.org/10.1371/journal.pntd.0006331

Merkel, D. (2014). Docker: Lightweight Linux containers for consistent development and deployment. *Linux Journal, 2014*(239), Artículo 2. https://www.linuxjournal.com/content/docker-lightweight-linux-containers-consistent-development-and-deployment

Mordecai, E. A., Cohen, J. M., Evans, M. V., Gudapati, P., Johnson, L. R., Lippi, C. A., Miazgowicz, K., Murdock, C. C., Rohr, J. R., Ryan, S. J., Savage, V., Shocket, M. S., Stewart Ibarra, A., Thomas, M. B., y Weikel, D. P. (2017). Detecting the impact of temperature on transmission of Zika, dengue, and chikungunya using mechanistic models. *PLOS Neglected Tropical Diseases, 11*(4), Artículo e0005568. https://doi.org/10.1371/journal.pntd.0005568

Mwachui, M. A., Crump, L., Hartskeerl, R., Zinsstag, J., y Hattendorf, J. (2015). Environmental and behavioural determinants of leptospirosis transmission: A systematic review. *PLOS Neglected Tropical Diseases, 9*(9), Artículo e0003843. https://doi.org/10.1371/journal.pntd.0003843

Naing, C., Reid, S. A., Aye, S. N., Htet, N. H., y Ambu, S. (2019). Risk factors for human leptospirosis following flooding: A meta-analysis of observational studies. *PLOS ONE, 14*(5), Artículo e0217643. https://doi.org/10.1371/journal.pone.0217643

OCHA Field Information Services Section. (s. f.). *Ecuador – Subnational administrative boundaries* [Conjunto de datos]. Humanitarian Data Exchange. Recuperado el 9 de diciembre de 2026, de https://data.humdata.org/dataset/cod-ab-ecu

Open-Meteo. (s. f.). *Historical weather API*. Recuperado el 9 de diciembre de 2026, de https://open-meteo.com/en/docs/historical-weather-api

Pan American Health Organization. (2024, 7 de octubre). *Epidemiological alert: Increase in dengue cases in the Americas Region*. https://www.paho.org/en/documents/epidemiological-alert-increase-dengue-cases-americas-region-7-october-2024

Pekel, J.-F., Cottam, A., Gorelick, N., y Belward, A. S. (2016). High-resolution mapping of global surface water and its long-term changes. *Nature, 540*(7633), 418–422. https://doi.org/10.1038/nature20584

Racloz, V., Ramsey, R., Tong, S., y Hu, W. (2012). Surveillance of dengue fever virus: A review of epidemiological models and early warning systems. *PLoS Neglected Tropical Diseases, 6*(5), Artículo e1648. https://doi.org/10.1371/journal.pntd.0001648

Shvachko, K., Kuang, H., Radia, S., y Chansler, R. (2010). The Hadoop distributed file system. En *2010 IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST)* (pp. 1–10). IEEE. https://doi.org/10.1109/MSST.2010.5496972

Stewart-Ibarra, A. M., y Lowe, R. (2013). Climate and non-climate drivers of dengue epidemics in southern coastal Ecuador. *The American Journal of Tropical Medicine and Hygiene, 88*(5), 971–981. https://doi.org/10.4269/ajtmh.12-0478

Torres, R., Snoeij, P., Geudtner, D., Bibby, D., Davidson, M., Attema, E., Potin, P., Rommen, B., Floury, N., Brown, M., Traver, I. N., Deghaye, P., Duesmann, B., Rosich, B., Miranda, N., Bruno, C., L'Abbate, M., Croci, R., Pietropaolo, A., … Rostan, F. (2012). GMES Sentinel-1 mission. *Remote Sensing of Environment, 120*, 9–24. https://doi.org/10.1016/j.rse.2011.05.028

Twele, A., Cao, W., Plank, S., y Martinis, S. (2016). Sentinel-1-based flood mapping: A fully automated processing chain. *International Journal of Remote Sensing, 37*(13), 2990–3004. https://doi.org/10.1080/01431161.2016.1192304

UN-SPIDER. (s. f.). *Recommended practice: Flood mapping and damage assessment using Sentinel-1 SAR data in Google Earth Engine – Step-by-step*. United Nations Office for Outer Space Affairs. Recuperado el 9 de diciembre de 2026, de https://un-spider.org/advisory-support/recommended-practices/recommended-practice-google-earth-engine-flood-mapping/step-by-step

World Meteorological Organization. (2023, 4 de julio). *World Meteorological Organization declares onset of El Niño conditions* [Comunicado de prensa]. https://wmo.int/media/news/world-meteorological-organization-declares-onset-of-el-nino-conditions

World Meteorological Organization. (2024). *State of the climate in Latin America and the Caribbean 2023* (WMO-No. 1351). https://wmo.int/resources/publication-series/state-of-climate-latin-america-and-caribbean/state-of-climate-latin-america-and-caribbean-2023

Zaharia, M., Chowdhury, M., Das, T., Dave, A., Ma, J., McCauley, M., Franklin, M. J., Shenker, S., y Stoica, I. (2012). Resilient distributed datasets: A fault-tolerant abstraction for in-memory cluster computing. En *9th USENIX Symposium on Networked Systems Design and Implementation (NSDI 12)* (pp. 15–28). USENIX Association. https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia

Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., Meng, X., Rosen, J., Venkataraman, S., Franklin, M. J., Ghodsi, A., Gonzalez, J., Shenker, S., y Stoica, I. (2016). Apache Spark: A unified engine for big data processing. *Communications of the ACM, 59*(11), 56–65. https://doi.org/10.1145/2934664

Zippenfenig, P. (2024). *Open-Meteo.com weather API* [Software]. Zenodo. https://doi.org/10.5281/zenodo.7970649
