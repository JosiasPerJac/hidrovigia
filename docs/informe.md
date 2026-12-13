# Alerta temprana de brotes de dengue y leptospirosis después de inundaciones en Ecuador

Josias Perez y Gabriel Miño

Universidad Espíritu Santo (UEES)

Procesamiento Masivo de Datos (2026_199_UCOM1358_81)

Profesor Oscar Dario Leon Granizo

14 de diciembre de 2026

## Resumen

HidroVigía es un prototipo de vigilancia que estima el riesgo de brote de dengue y leptospirosis con dos a cuatro semanas de anticipación en las 24 provincias de Ecuador. Integra conteos del Ministerio de Salud Pública, precipitación, temperatura, humedad, agua superficial y densidad poblacional en HDFS, Kafka y Spark. El conjunto integrado comprende 8568 observaciones de provincia por semana. Se compararon Random Forest y árboles potenciados por gradiente (GBT) con entrenamiento de 2020 a 2024 y prueba de 2025 a 2026. En dengue, GBT identificó el 93,5 % de las provincia-semanas con brote posterior, pero su precisión de 0,664 apenas superó la prevalencia de 0,660 y su área bajo la curva ROC fue de 0,606, lo que indica una discriminación limitada. En leptospirosis, GBT detectó el 68,0 % frente al 44,2 % de Random Forest, con 108 y 46 falsas alertas, respectivamente. Una reproducción de 361 semanas verificó 17 328 mensajes de entrada y 17 136 alertas en Kafka y HDFS, usadas por un tablero provincial. La cobertura parcial de la vigilancia, especialmente para dengue en 2026 y para leptospirosis durante el ajuste, limita la interpretación de las métricas y exige validación prospectiva antes de un uso operativo.

*Palabras clave:* dengue, leptospirosis, alerta temprana, vigilancia epidemiológica, procesamiento de flujos

## Introducción

El dengue y la leptospirosis son enfermedades sensibles al clima que, en la costa del Ecuador, comparten un detonante: el exceso de agua. Las inundaciones crean criaderos para *Aedes aegypti* y favorecen el contacto con agua o suelo contaminados por *Leptospira* (Lau et al., 2010). En Ecuador, las hospitalizaciones por leptospirosis entre 2000 y 2020 se concentraron en la costa central y norte y en la Amazonía sur, con picos en períodos lluviosos (Calvopiña et al., 2022).

El período de estudio incluye El Niño de 2023–2024. En 2023, el fenómeno contribuyó a lluvias intensas e inundaciones en las costas de Ecuador y Perú (World Meteorological Organization, 2024). Hasta la semana epidemiológica 36 de 2024, Ecuador había notificado 51 008 casos de dengue, un 170 % más que en las mismas semanas del año anterior (Pan American Health Organization, 2024). La vigilancia temprana puede ayudar a preparar los servicios, orientar la inspección territorial y advertir a la población (Hussain-Alkhateeb et al., 2018; Lowe et al., 2017).

El estudio construye y evalúa HidroVigía, un sistema que estima el riesgo de brote con dos a cuatro semanas de anticipación en las 24 provincias de Ecuador. Integra datos de salud, ambiente y población, compara dos modelos con una prueba temporal y verifica la entrega de alertas mediante una reproducción histórica.

## Marco teórico

### Clima, agua y transmisión

La temperatura modula el ciclo de *Ae. aegypti* y la transmisión del dengue. Los modelos mecanicistas estiman un máximo cercano a 29 °C (Mordecai et al., 2017). En El Oro se observaron asociaciones con la lluvia del mes anterior, la temperatura mínima de dos meses antes y El Niño de tres meses antes (Stewart-Ibarra y Lowe, 2013). La relación también depende de las condiciones locales. En Brasil, tanto la humedad extrema como la sequía precedieron aumentos de riesgo en distintos intervalos (Lowe et al., 2021).

El contacto con agua de inundación se ha asociado con la leptospirosis (Lau et al., 2010; Naing et al., 2019). Su incubación se extiende de tres días a un mes (Haake y Levett, 2015). En Manila, los ingresos hospitalarios alcanzaron un máximo dos semanas después de las lluvias y parte de la asociación se explicó por inundaciones (Matsushita et al., 2018). Estos retrasos orientaron la selección de rezagos de una a cuatro semanas.

### Alerta temprana y canal endémico

La alerta temprana combina datos de vigilancia con indicadores climáticos. EWARS se ha probado con diseños por distrito en Brasil, Malasia y México (Hussain-Alkhateeb et al., 2018). En Machala se anticipó un pico de dengue en 2016 con pronósticos de lluvia, temperatura mínima y El Niño (Lowe et al., 2017). Para distinguir un brote, el canal endémico compara los conteos observados con su rango histórico en un período comparable. Bortman (1999) describió una variante basada en tasas históricas y media geométrica.

### Observación de la Tierra

Sentinel-1 capta imágenes de radar de apertura sintética en banda C (Torres et al., 2012). El agua abierta y en calma devuelve poca retrodispersión (European Space Agency [ESA], s. f.), lo que permite estimar áreas inundadas por comparación temporal (Clement et al., 2018; Twele et al., 2016). UN-SPIDER (s. f.) propone comparar imágenes en polarización VH y aplicar máscaras de agua permanente y pendiente. El cálculo se ejecutó en Google Earth Engine (Gorelick et al., 2017), con JRC Global Surface Water y HydroSHEDS como capas auxiliares (Lehner et al., 2008; Pekel et al., 2016).

CHIRPS combina estimaciones satelitales y datos de estaciones (Funk et al., 2015). La versión 3 actualiza los insumos y corrige sesgos de medición de la precipitación (Funk et al., 2026). ERA5 es el reanálisis atmosférico que aporta las variables de temperatura y humedad (Hersbach et al., 2020).

### Procesamiento distribuido

HDFS distribuye y almacena los datos (Shvachko et al., 2010). Apache Spark permite integrarlos, procesarlos por lotes y en flujos, y entrenar modelos sobre el mismo motor (Armbrust et al., 2015; Zaharia et al., 2016). Kafka separa productores y consumidores mediante tópicos (Kreps et al., 2011). Parquet guarda los resultados en forma columnar y Docker hace reproducible el despliegue local (Apache Software Foundation, s. f.; Merkel, 2014).

## Metodología

### Arquitectura del sistema

El sistema se despliega con Docker Compose (Figura 1). Programas de Python descargan, validan y agregan las fuentes por provincia y semana en `/raw`. Spark integra los datos y publica `/processed/casos`, `/processed/clima` y `/processed/features`. Kafka recibe los históricos en `casos-reportados` y `clima`. Spark usa los modelos de `/models`, publica las alertas en `alertas-riesgo` y conserva en HDFS la copia que consulta el tablero. Los límites de memoria de los servicios permanentes suman 6656 MiB. Los volúmenes conservan los datos al recrear los contenedores. Las Figuras 2 y 3 documentan el despliegue inicial. La cadena completa se comprobó en Windows con Docker y WSL 2.

**Figura 1**

*Arquitectura del sistema de alerta temprana*

![Diagrama de la arquitectura: fuentes, ingesta en Python, HDFS, Spark, Kafka y tablero](figuras/arquitectura.png)

*Nota.* Elaboración propia. El tablero consulta la copia Parquet de las alertas en HDFS y lee además casos y clima de `/processed`, los límites de `/raw/geo` y las métricas de `/models`.

**Figura 2**

*Servicios del clúster en ejecución en Docker Desktop*

![Contenedores del clúster en Docker Desktop](capturas/01-docker-cluster.jpg)

*Nota.* Captura propia del despliegue local, recortada a la lista de contenedores.

**Figura 3**

*Zonas de HDFS en la interfaz web del NameNode*

![Directorios /raw, /processed y /models en la interfaz del NameNode](capturas/02-hdfs-directorios.jpg)

*Nota.* Captura propia de la interfaz de HDFS en `localhost:9870`, recortada al listado de la raíz.

### Unidad de análisis y fuentes

La unidad de análisis es la provincia por semana epidemiológica para las 24 provincias de Ecuador. El calendario de los Centers for Disease Control and Prevention (s. f.) empieza cada semana en domingo. En el período, 2020 y 2025 tienen semana 53. El conjunto de modelado va de 2020-SE01 a 2026-SE43 y suma 357 semanas y 8568 filas. La Tabla 1 resume las fuentes.

**Tabla 1**

*Fuentes de datos y cortes utilizados*

| Fuente | Variable | Resolución | Cobertura o corte |
| --- | --- | --- | --- |
| Gacetas del MSP | Casos semanales de dengue y leptospirosis | Provincia y semana | Descarga del 9 de diciembre de 2026. Cobertura parcial (Tabla 2). |
| CHIRPS v3.0, UCSB | Precipitación diaria | 0,05° | Diciembre de 2019 a octubre de 2026 |
| ERA5 vía Open-Meteo | Temperatura y humedad diarias a 2 m | 0,25° | Diciembre de 2019 a diciembre de 2026 |
| Sentinel-1 GRD | Agua nueva a partir del radar VH | Malla de unos 100 m | Diciembre de 2019 a diciembre de 2026 |
| COD-AB de Ecuador e INEC | Límites provinciales y población | Provincia | Cartografía de 2017 y proyección poblacional para 2020 |

*Nota.* MSP = Ministerio de Salud Pública; INEC = Instituto Nacional de Estadística y Censos. La cobertura de cada fuente puede superar el corte común de 2026-SE43.

#### Casos

Se localizaron 666 PDF únicos en los índices de gacetas (Ministerio de Salud Pública [MSP], s. f.-a, s. f.-b). La extracción cotejó el período de la cabecera con el índice, distinguió conteos de tasas y exigió que la suma provincial coincidiera con el total nacional. Los acumulados se pasaron a conteos semanales por diferencia entre semanas consecutivas del mismo año. Se aceptaron 328 documentos. Una semana se consideró verificada si sus 24 provincias tenían conteos válidos (Tabla 2).

**Tabla 2**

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

*Nota.* La última semana verificada fue 2025-SE22 para dengue y 2026-SE28 para leptospirosis.

#### Lluvia, temperatura y humedad

Se usó el producto final diario CHIRPS 3.0 (Funk et al., 2026) y el modelo `era5` explícito de la interfaz histórica de Open-Meteo (Open-Meteo, s. f.; Zippenfenig, 2024). Las medias provinciales se ponderaron por el área de intersección entre celda y provincia. La lluvia semanal fue la suma de los siete días y las demás variables, su media. ERA5 se procesó sin corrección por altitud y con días civiles locales.

#### Agua superficial

Se comparó cada imagen de radar VH con la mediana de imágenes de la misma órbita y pasada del año histórico de referencia. Un píxel se marcó como agua nueva si era más oscuro que la referencia y superaba el umbral del cociente de retrodispersión de 1,25. Se excluyeron el agua de alta estacionalidad, las pendientes de 5° o más y las manchas de menos de ocho píxeles. El porcentaje semanal se obtuvo al unir las detecciones y dividir su área por el área observada. Con menos del 50 % de cobertura se arrastró el último valor observado. Se imputaron 960 filas, de las cuales 674 corresponden a 2022–2024, cuando operaba un solo satélite de la constelación (ESA, 2022, 2024). La Figura 4 muestra un ejemplo de Los Ríos y Guayas.

**Figura 4**

*Agua nueva detectada con Sentinel-1 en Los Ríos y Guayas, semana del 12 al 18 de marzo de 2023*

![Mapa de Earth Engine con agua nueva en azul y límites provinciales en amarillo](capturas/03-earth-engine-agua.jpg)

*Nota.* Captura propia del editor de código de Google Earth Engine,
recortada al panel del mapa; 20 imágenes en la semana. Contiene datos
modificados de Copernicus Sentinel (2022–2023).

#### Cartografía y población

Se usaron los límites COD-AB de Ecuador (OCHA Field Information Services Section, s. f.) y la proyección poblacional de 2020 (Instituto Nacional de Estadística y Censos, s. f.). La densidad se calculó dividiendo la población por el área geodésica de cada provincia.

### Integración y construcción de variables

Spark validó huellas, tipos, claves y fechas de entrada y cruzó las tablas sobre una rejilla provincial completa, de 2019-SE49 a 2026-SE43. Las cuatro semanas de 2019 aportaron antecedentes para los rezagos. La tabla de modelado reúne conteos de dengue y leptospirosis, lluvia y sus rezagos de una a cuatro semanas, temperatura, humedad, porcentaje de agua y densidad. Un índice epidemiológico absoluto mantiene la correspondencia de los rezagos en el cambio de año. Los conteos faltantes se conservaron nulos. Las salidas en Parquet se publicaron previa relectura y comprobación de su contenido (Figura 5).

**Figura 5**

*Trabajos batch completados en la interfaz del Spark master*

![Interfaz del Spark master con las aplicaciones hidrovigia-integrar e hidrovigia-variables finalizadas](capturas/04-spark-batch.jpg)

*Nota.* Captura propia de la interfaz de Spark en `localhost:8080`, recortada a las aplicaciones completadas y sin la columna vacía de recursos por ejecutor. Muestra dos ejecuciones completas de cada trabajo.

### Etiquetas y evaluación de los modelos

El canal endémico se definió por provincia, enfermedad y semana como la media más dos desviaciones estándar muestrales de los casos reportados. Se empleó la semana equivalente de otros años cuando había al menos tres años con datos. Si faltaba cobertura, se ampliaba la ventana a una semana vecina por lado y después a dos. A diferencia de Bortman (1999), que trabaja con tasas, media geométrica e intervalo de confianza, esta variante usó conteos, media aritmética y desviación estándar. Al etiquetar un año de entrenamiento se excluyeron sus propios conteos del canal. Para evaluar 2025 y 2026 se fijó la referencia en 2020–2024. El objetivo fue positivo si alguna de las semanas *t* + 2 a *t* + 4 superó su umbral, negativo si se evaluaron las tres y ninguna lo superó, e indeterminado en los demás casos. En el entrenamiento se excluyeron las ventanas que cruzaban al período de prueba.

Se entrenaron Random Forest (Breiman, 2001) y árboles potenciados por gradiente (GBT; Friedman, 2001) en Spark MLlib para cada enfermedad. Ambos recibieron las mismas variables, incluida la semana epidemiológica. En los predictores, los casos faltantes y sus rezagos se representaron mediante un valor fuera del dominio de conteos. Las etiquetas indeterminadas se excluyeron y se ponderaron las clases de manera inversa a su frecuencia. Para el ajuste temporal se reservó 2024 y se recalculó el canal con 2020–2023. Se compararon profundidades 3 y 5 y umbrales de 0,2 a 0,8. El orden de selección priorizó F2, que da más peso a la sensibilidad, porque los errores tienen costos asimétricos: un brote omitido retrasa el control vectorial, la búsqueda de casos y la preparación de los servicios, mientras que una falsa alerta cuesta una verificación. Se reentrenó con 2020–2024 y se midieron sensibilidad (*recall*), precisión, F1 y área bajo la curva ROC (AUC ROC) en 2025–2026. El ajuste de leptospirosis usó profundidad 3 y umbral 0,5 fijados de antemano por falta de etiquetas evaluables para entrenar en el corte interno.

### Reproducción en Kafka y alertas en flujo

Dos productores de Python leen `/processed/casos` y `/processed/clima` y publican una semana epidemiológica a la vez en los tópicos `casos-reportados` y `clima`, con una pausa configurable entre semanas. Cada mensaje es un JSON con `provincia_cod`, `anio`, `semana_epi` y los valores de la semana. La clave es la provincia y una cabecera identifica la reproducción. El productor espera la confirmación de Kafka antes de pasar a la semana siguiente. Un trabajo de Spark Structured Streaming consume ambos tópicos, los une por reproducción, provincia y semana, reconstruye los rezagos de cuatro semanas y añade la densidad poblacional. Después aplica el modelo seleccionado para cada enfermedad. El riesgo es alto si la probabilidad alcanza el umbral del modelo, 0,20 para dengue y 0,50 para leptospirosis; medio si alcanza la mitad de ese umbral, y bajo en los demás casos. Cada lote publica las alertas en `alertas-riesgo` y guarda una copia Parquet en `/streaming/riesgo/alertas`, que consulta el tablero.

## Resultados

### Cobertura y desempeño predictivo

La integración produjo 8568 filas, con una etiqueta por enfermedad y provincia-semana. Las 6264 filas del período de entrenamiento aportaron 3641 etiquetas determinadas de dengue y 239 de leptospirosis. La evaluación de dengue abarcó 371 filas de 2025, pues en 2026 no hubo semanas con conteos verificados. En leptospirosis se evaluaron 518 filas, 266 de 2025 y 252 de 2026 (Tabla 3).

**Tabla 3**

*Etiquetas por enfermedad y período*

| Período | Enfermedad | Positivas | Negativas | Indeterminadas |
| --- | --- | ---: | ---: | ---: |
| Entrenamiento 2020–2024 | Dengue | 1260 | 2381 | 2623 |
| Entrenamiento 2020–2024 | Leptospirosis | 95 | 144 | 6025 |
| Prueba 2025–2026 | Dengue | 245 | 126 | 1933 |
| Prueba 2025–2026 | Leptospirosis | 278 | 240 | 1786 |

*Nota.* Las cifras corresponden a filas de provincia por semana. Ventanas cercanas pueden etiquetarse con el mismo brote.

GBT quedó seleccionado para dengue con la validación de 2024. En la prueba detectó 229 de 245 positivos y registró 116 falsas alertas. Random Forest detectó los 245 positivos al alertar en las 371 filas. Para leptospirosis, Random Forest se preseleccionó como modelo provisional antes de abrir la prueba. GBT detectó 189 de 278 positivos y Random Forest, 123. Las falsas alertas fueron 108 y 46, respectivamente. El mayor AUC ROC en esta enfermedad correspondió a Random Forest (Tabla 4 y Figura 6).

**Tabla 4**

*Desempeño en el período de prueba por enfermedad y clasificador*

| Enfermedad | Modelo | Umbral | Sensibilidad | Precisión | F1 | AUC ROC |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Dengue | Random Forest | 0,20 | 1,000 | 0,660 | 0,795 | 0,582 |
| Dengue | GBT | 0,20 | 0,935 | 0,664 | 0,776 | 0,606 |
| Leptospirosis | Random Forest | 0,50 | 0,442 | 0,728 | 0,550 | 0,705 |
| Leptospirosis | GBT | 0,50 | 0,680 | 0,636 | 0,657 | 0,672 |

*Nota.* GBT = árboles potenciados por gradiente; AUC ROC = área bajo la curva ROC. La sensibilidad es la proporción de positivos detectados y la precisión, la proporción de alertas que correspondieron a positivos. La prevalencia de positivos fue de 0,660 en dengue y de 0,537 en leptospirosis; alertar en todas las filas daría F1 de 0,795 y 0,699, respectivamente.

**Figura 6**

*Comparación de los cuatro modelos en el período de prueba*

![Resumen de métricas de Random Forest y GBT para dengue y leptospirosis](capturas/06-metricas-modelos.png)

*Nota.* Captura del reporte generado a partir de las métricas verificadas en HDFS.

### Reproducción, alertas y tablero

Los productores reprodujeron 361 semanas, de 2019-SE49 a 2026-SE43, con 8664 mensajes por tópico. La relectura de Kafka verificó el contenido y el orden por provincia frente a HDFS (Figura 7). Se verificaron 17 136 alertas en `alertas-riesgo` y su copia en HDFS, sin duplicados en la ejecución observada. Para dengue se obtuvieron 6390 alertas de riesgo alto, 1351 de nivel medio y 827 de nivel bajo. Para leptospirosis se obtuvieron 2313, 4889 y 1366, respectivamente. Estos conteos corresponden a la demostración histórica y abarcan también el período de entrenamiento.

**Figura 7**

*Tópicos de casos y clima durante la reproducción histórica*

![Kafka UI con los tópicos de casos y clima durante la reproducción](capturas/05-kafka-mensajes.png)

*Nota.* Captura propia durante el envío, recortada a la lista de tópicos. La interfaz muestra 1704 mensajes por tópico en ese momento. El total verificado al terminar fue de 8664 por tópico.

El tablero actual consulta los cortes de alertas en HDFS cada 15 segundos mientras está abierto. Los filtros permiten elegir la enfermedad, la reproducción y la semana epidemiológica. Los indicadores resumen cuántas provincias tienen alerta por nivel de riesgo. El mapa incluye Galápagos y enlaza la provincia seleccionada con el ranking y el historial. La Figura 8 muestra el panorama de dengue en 2025-SE12 de una reproducción de demostración, con Napo seleccionada. En ese corte, 16 provincias tenían riesgo alto, seis riesgo medio y dos riesgo bajo.

La gráfica cruza los casos verificados con la lluvia semanal y deja huecos cuando falta el conteo de casos. El portal incorpora un recorrido ilustrativo desde los tópicos de Kafka hasta el tablero, junto con la comparación de Random Forest y GBT por enfermedad. Esa comparación usa las métricas nacionales de la prueba temporal e incluye matrices de confusión.

**Figura 8**

*Panorama nacional de riesgo de dengue y ranking provincial*

![Indicadores nacionales, mapa de Ecuador y ranking de intervención, con Napo seleccionada](capturas/07-dashboard.png)

*Nota.* Captura propia del tablero en `localhost:8502` tras reproducir de 2025-SE06 a 2025-SE12. El 75,1 % de Napo es la probabilidad estimada por el modelo de dengue para ese corte.


## Discusión

Priorizar la sensibilidad reduce los brotes omitidos y puede aumentar la carga de verificar falsas alertas. Las métricas deben leerse frente a una regla que alerta en todas las filas: con la prevalencia de la prueba, esa regla obtiene F1 de 0,795 en dengue y de 0,699 en leptospirosis. En dengue, Random Forest reprodujo esa regla al alertar en toda la muestra. La precisión de GBT (0,664) apenas superó la prevalencia (0,660) y su AUC ROC de 0,606 indica una discriminación limitada. En leptospirosis, ningún modelo superó el F1 de esa regla, aunque Random Forest obtuvo el mayor AUC ROC (0,705) y GBT detectó más positivos al umbral de 0,5. El Random Forest que aplica el flujo de alertas a leptospirosis sigue siendo provisional, porque no pudo ajustarse en el corte interno.

### Limitaciones

El canal se estimó con cinco años de cobertura parcial. En dengue, solo 4 de las 52 semanas del año tuvieron los cinco años de referencia; 27 tuvieron cuatro, 18 tres, 2 dos y 1 ninguno. En leptospirosis ninguna semana superó tres años: 8 tuvieron tres, 21 dos, 19 uno y 4 ninguno. Por eso, todas las semanas evaluadas del entrenamiento y 576 de las 744 de la prueba requirieron semanas vecinas. En 2020 hubo 47 semanas verificadas para dengue y ninguna para leptospirosis. Márquez et al. (2023) documentaron una interrupción de la vigilancia activa durante las restricciones por COVID-19 en el norte de Ecuador y señalaron el posible subregistro de dengue. Las causas de los huecos en las gacetas siguen indeterminadas.

El canal mide el exceso sobre la historia de cada provincia, no la magnitud del brote. En provincias de baja incidencia el umbral fue mínimo: su mediana fue de tres casos o menos en Azuay, Carchi, Chimborazo, Imbabura, Tungurahua y Galápagos, y de cero en Carchi y Tungurahua. En leptospirosis, un solo caso bastó para superar el umbral en 89 de las 127 semanas con brote de la prueba. La etiqueta de dengue fue positiva en el 70,6 % de las provincia-semanas evaluables de 2024, año epidémico en la región. Por ello, un riesgo alto en el tablero indica la probabilidad de superar el canal propio de la provincia, no un número elevado de casos.

El corte interno de leptospirosis careció de etiquetas para entrenar. La selección de filas evaluables y los horizontes solapados limitan la representatividad e independencia de las observaciones. El porcentaje de agua derivado de Sentinel-1 incluye imputaciones y puede captar superficies agrícolas o salinas. La agregación provincial también oculta focos locales. El flujo se verificó con una reproducción histórica y sus conteos demuestran la entrega de mensajes. Quedan pendientes la calibración de las puntuaciones, la comprobación con reportes que lleguen prospectivamente y una evaluación con más temporadas observadas.

## Conclusiones

HidroVigía integró las fuentes epidemiológicas y ambientales de las 24 provincias y completó la ruta desde la reproducción semanal en Kafka hasta la consulta de alertas en el tablero. La demostración verificó la generación, publicación y almacenamiento de 17 136 alertas.

La comparación temporal mostró que el rendimiento depende de la enfermedad, el umbral y la cobertura de la vigilancia. GBT aportó la mayor AUC ROC en dengue y la mayor sensibilidad al umbral evaluado en leptospirosis. El alcance actual es el de un prototipo retrospectivo. Ampliar las series verificadas y medir su desempeño prospectivo son pasos necesarios para sustentar una decisión de intervención.

## Referencias

Apache Software Foundation. (s. f.). *Overview*. Apache Parquet. Recuperado el 9 de diciembre de 2026, de https://parquet.apache.org/docs/overview/

Armbrust, M., Xin, R. S., Lian, C., Huai, Y., Liu, D., Bradley, J. K., Meng, X., Kaftan, T., Franklin, M. J., Ghodsi, A., y Zaharia, M. (2015). Spark SQL: Relational data processing in Spark. En *Proceedings of the 2015 ACM SIGMOD International Conference on Management of Data* (pp. 1383–1394). ACM. https://doi.org/10.1145/2723372.2742797

Bortman, M. (1999). Elaboración de corredores o canales endémicos mediante planillas de cálculo. *Revista Panamericana de Salud Pública, 5*(1), 1–8. https://doi.org/10.1590/S1020-49891999000100001

Breiman, L. (2001). Random forests. *Machine Learning, 45*(1), 5–32. https://doi.org/10.1023/A:1010933404324

Calvopiña, M., Vásconez, E., Coral-Almeida, M., Romero-Alvarez, D., Garcia-Bereguiain, M. A., y Orlando, A. (2022). Leptospirosis: Morbidity, mortality, and spatial distribution of hospitalized cases in Ecuador. A nationwide study 2000-2020. *PLOS Neglected Tropical Diseases, 16*(5), Artículo e0010430. https://doi.org/10.1371/journal.pntd.0010430

Centers for Disease Control and Prevention. (s. f.). *MMWR weeks* [Hoja informativa]. https://ndc.services.cdc.gov/wp-content/uploads/MMWR_Week_overview.pdf

Clement, M. A., Kilsby, C. G., y Moore, P. (2018). Multi-temporal synthetic aperture radar flood mapping using change detection. *Journal of Flood Risk Management, 11*(2), 152–168. https://doi.org/10.1111/jfr3.12303

European Space Agency. (s. f.). *S1 applications*. SentiWiki. Recuperado el 9 de diciembre de 2026, de https://sentiwiki.copernicus.eu/web/s1-applications

European Space Agency. (2022, 3 de agosto). *Mission ends for Copernicus Sentinel-1B satellite*. https://www.esa.int/Applications/Observing_the_Earth/Copernicus/Sentinel-1/Mission_ends_for_Copernicus_Sentinel-1B_satellite

European Space Agency. (2024, 5 de diciembre). *Double win for Europe: Sentinel-1C and Vega-C take to the skies*. https://esa.int/Applications/Observing_the_Earth/Copernicus/Sentinel-1/Double_win_for_Europe_Sentinel-1C_and_Vega-C_take_to_the_skies

Friedman, J. H. (2001). Greedy function approximation: A gradient boosting machine. *The Annals of Statistics, 29*(5), 1189–1232. https://doi.org/10.1214/aos/1013203451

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

Márquez, S., Lee, G., Gutiérrez, B., Bennett, S., Coloma, J., Eisenberg, J. N. S., y Trueba, G. (2023). Phylogenetic analysis of transmission dynamics of dengue in large and small population centers, northern Ecuador. *Emerging Infectious Diseases, 29*(5), 888–897. https://doi.org/10.3201/eid2905.221226

Matsushita, N., Ng, C. F. S., Kim, Y., Suzuki, M., Saito, N., Ariyoshi, K., Salva, E. P., Dimaano, E. M., Villarama, J. B., Go, W. S., y Hashizume, M. (2018). The non-linear and lagged short-term relationship between rainfall and leptospirosis and the intermediate role of floods in the Philippines. *PLOS Neglected Tropical Diseases, 12*(4), Artículo e0006331. https://doi.org/10.1371/journal.pntd.0006331

Merkel, D. (2014). Docker: Lightweight Linux containers for consistent development and deployment. *Linux Journal, 2014*(239), Artículo 2. https://www.linuxjournal.com/content/docker-lightweight-linux-containers-consistent-development-and-deployment

Ministerio de Salud Pública. (s. f.-a). *Gacetas de enfermedades zoonóticas*. Recuperado el 9 de diciembre de 2026, de https://www.salud.gob.ec/enfermedades-zoonoticas/

Ministerio de Salud Pública. (s. f.-b). *Gacetas vectoriales*. Recuperado el 9 de diciembre de 2026, de https://www.salud.gob.ec/gacetas-vectoriales/

Mordecai, E. A., Cohen, J. M., Evans, M. V., Gudapati, P., Johnson, L. R., Lippi, C. A., Miazgowicz, K., Murdock, C. C., Rohr, J. R., Ryan, S. J., Savage, V., Shocket, M. S., Stewart Ibarra, A., Thomas, M. B., y Weikel, D. P. (2017). Detecting the impact of temperature on transmission of Zika, dengue, and chikungunya using mechanistic models. *PLOS Neglected Tropical Diseases, 11*(4), Artículo e0005568. https://doi.org/10.1371/journal.pntd.0005568

Naing, C., Reid, S. A., Aye, S. N., Htet, N. H., y Ambu, S. (2019). Risk factors for human leptospirosis following flooding: A meta-analysis of observational studies. *PLOS ONE, 14*(5), Artículo e0217643. https://doi.org/10.1371/journal.pone.0217643

OCHA Field Information Services Section. (s. f.). *Ecuador – Subnational administrative boundaries* [Conjunto de datos]. Humanitarian Data Exchange. Recuperado el 9 de diciembre de 2026, de https://data.humdata.org/dataset/cod-ab-ecu

Open-Meteo. (s. f.). *Historical weather API*. Recuperado el 9 de diciembre de 2026, de https://open-meteo.com/en/docs/historical-weather-api

Pan American Health Organization. (2024, 7 de octubre). *Epidemiological alert: Increase in dengue cases in the Americas Region*. https://www.paho.org/en/documents/epidemiological-alert-increase-dengue-cases-americas-region-7-october-2024

Pekel, J.-F., Cottam, A., Gorelick, N., y Belward, A. S. (2016). High-resolution mapping of global surface water and its long-term changes. *Nature, 540*(7633), 418–422. https://doi.org/10.1038/nature20584

Shvachko, K., Kuang, H., Radia, S., y Chansler, R. (2010). The Hadoop distributed file system. En *2010 IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST)* (pp. 1–10). IEEE. https://doi.org/10.1109/MSST.2010.5496972

Stewart-Ibarra, A. M., y Lowe, R. (2013). Climate and non-climate drivers of dengue epidemics in southern coastal Ecuador. *The American Journal of Tropical Medicine and Hygiene, 88*(5), 971–981. https://doi.org/10.4269/ajtmh.12-0478

Torres, R., Snoeij, P., Geudtner, D., Bibby, D., Davidson, M., Attema, E., Potin, P., Rommen, B., Floury, N., Brown, M., Traver, I. N., Deghaye, P., Duesmann, B., Rosich, B., Miranda, N., Bruno, C., L'Abbate, M., Croci, R., Pietropaolo, A., … Rostan, F. (2012). GMES Sentinel-1 mission. *Remote Sensing of Environment, 120*, 9–24. https://doi.org/10.1016/j.rse.2011.05.028

Twele, A., Cao, W., Plank, S., y Martinis, S. (2016). Sentinel-1-based flood mapping: A fully automated processing chain. *International Journal of Remote Sensing, 37*(13), 2990–3004. https://doi.org/10.1080/01431161.2016.1192304

UN-SPIDER. (s. f.). *Recommended practice: Flood mapping and damage assessment using Sentinel-1 SAR data in Google Earth Engine – Step-by-step*. United Nations Office for Outer Space Affairs. Recuperado el 9 de diciembre de 2026, de https://un-spider.org/advisory-support/recommended-practices/recommended-practice-google-earth-engine-flood-mapping/step-by-step

World Meteorological Organization. (2024). *State of the climate in Latin America and the Caribbean 2023* (WMO-No. 1351). https://wmo.int/resources/publication-series/state-of-climate-latin-america-and-caribbean/state-of-climate-latin-america-and-caribbean-2023

Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., Meng, X., Rosen, J., Venkataraman, S., Franklin, M. J., Ghodsi, A., Gonzalez, J., Shenker, S., y Stoica, I. (2016). Apache Spark: A unified engine for big data processing. *Communications of the ACM, 59*(11), 56–65. https://doi.org/10.1145/2934664

Zippenfenig, P. (2024). *Open-Meteo.com weather API* [Software]. Zenodo. https://doi.org/10.5281/zenodo.7970649
