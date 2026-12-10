# Diccionario de datos

Los trabajos de Spark batch generan tres conjuntos en la zona `/processed` de
HDFS, todos en Parquet:

| Conjunto | Contenido | Trabajo |
| --- | --- | --- |
| `/processed/casos` | Casos semanales de dengue y leptospirosis del MSP | `spark/batch/integrar.py` |
| `/processed/clima` | Lluvia, temperatura, humedad y agua estancada, con las marcas de Sentinel-1 | `spark/batch/integrar.py` |
| `/processed/features` | Variables de modelado con rezagos de 1 a 4 semanas | `spark/batch/variables.py` |

## Convenciones

- **Clave:** `provincia_cod`, `anio` y `semana_epi`. Hay una fila por
  provincia y semana para las 24 provincias del catálogo.
- **Semana epidemiológica:** calendario CDC, de domingo a sábado. La SE1 es
  la semana que contiene el 4 de enero, y 2020 y 2025 tienen SE53. Los
  rezagos se toman de la semana CDC exacta, así que cruzan el cambio de año.
- **Particiones:** `anio` y `semana_epi`, en directorios como
  `anio=2023/semana_epi=11`. Al leer con Spark o pyarrow, esas dos columnas
  aparecen al final del esquema.
- **Valores nulos:** un nulo significa que la fuente no tiene un dato
  válido para esa semana. Nunca se sustituye por cero ni se interpola.
- **Tipos:** `string`, `int` (entero de 32 bits), `double`, `date` y
  `boolean` de Spark SQL.
- **Control:** cada conjunto incluye `_control.json`, que Spark omite al
  leer el Parquet. Registra:
  - fecha de generación, versión del código e identificador de ejecución;
  - rango de semanas;
  - bytes y SHA-256 de cada archivo de entrada;
  - filas, nulos por columna y semanas con dato por año;
  - filas excluidas o fuera de rango en cada fuente.

## Generación de referencia

Generada el 10 de diciembre de 2026 a partir de los cortes de cada fuente:

| Fuente | Corte | Documento |
| --- | --- | --- |
| MSP | 9 de diciembre de 2026 | [fecha de corte](fecha-corte.md) |
| CHIRPS | lluvia hasta el 31 de octubre de 2026 | [fecha de corte de clima y lluvia](fecha-corte-clima.md) |
| ERA5 | temperatura y humedad hasta el 2 de diciembre de 2026 | [fecha de corte de clima y lluvia](fecha-corte-clima.md) |
| Sentinel-1 | 5 de diciembre de 2026 | [fecha de corte de Sentinel-1](fecha-corte-sentinel.md) |

| Conjunto | Primera semana | Última semana | Semanas | Filas |
| --- | --- | --- | ---: | ---: |
| `/processed/casos` | 2019-SE49 | 2026-SE43 | 361 | 8664 |
| `/processed/clima` | 2019-SE49 | 2026-SE43 | 361 | 8664 |
| `/processed/features` | 2020-SE01 | 2026-SE43 | 357 | 8568 |

2026-SE43, del 25 al 31 de octubre, es la última semana en la que lluvia,
temperatura, humedad y agua están completas a la vez. Las cuatro semanas
de 2019 en `casos` y `clima` sirven de antecedentes para los rezagos de
2020-SE01 a 2020-SE04.

## `/processed/features`

Cada fila usa solo información de su semana y de semanas anteriores. Los
rezagos llegan hasta cuatro semanas antes, y un valor imputado de
`pct_agua` puede repetir una observación de hasta 10 semanas antes. Ningún
valor proviene de semanas posteriores.

| Columna | Tipo | Unidad | Descripción | Nulos |
| --- | --- | --- | --- | ---: |
| `provincia_cod` | string | — | Código INEC de dos dígitos | 0 |
| `provincia` | string | — | Nombre normalizado del catálogo, en mayúsculas | 0 |
| `anio` | int | — | Año epidemiológico CDC (partición) | 0 |
| `semana_epi` | int | — | Semana epidemiológica de 1 a 53 (partición) | 0 |
| `casos_dengue` | int | casos | Casos de dengue de la semana publicados por el MSP | 3648 |
| `casos_lepto` | int | casos | Casos de leptospirosis de la semana publicados por el MSP | 5616 |
| `casos_dengue_lag1` … `casos_dengue_lag4` | int | casos | Casos de dengue de 1 a 4 semanas antes | 3648 cada una |
| `casos_lepto_lag1` … `casos_lepto_lag4` | int | casos | Casos de leptospirosis de 1 a 4 semanas antes | 5616 cada una |
| `lluvia_mm` | double | mm | Lluvia acumulada en la semana (CHIRPS v3) | 0 |
| `lluvia_lag1` … `lluvia_lag4` | double | mm | Lluvia de 1 a 4 semanas antes | 0 |
| `pct_agua` | double | % | Porcentaje del área observada con agua nueva (Sentinel-1) | 0 |
| `temp_media` | double | °C | Temperatura media semanal del aire a 2 m (ERA5) | 0 |
| `humedad_media` | double | % | Humedad relativa media semanal a 2 m (ERA5) | 0 |
| `densidad_pob` | double | hab/km² | Población proyectada por el INEC para 2020 dividida por el área geodésica WGS84 | 0 |

La lluvia, la temperatura, la humedad, el agua, la densidad y los rezagos de
lluvia deben tener valor en todas las filas. Si falta alguno, el trabajo se
detiene y no publica nada.

### Semanas sin casos verificados

Solo las semanas con semanal verificado del MSP tienen casos. En las demás,
los casos y los rezagos que apuntan a ellas quedan nulos. Esas filas deben
excluirse o tratarse de forma explícita en cualquier cálculo, como canales
endémicos, etiquetas o modelos. Un nulo no equivale a cero casos.

| Año | Semanas con dengue | Semanas con leptospirosis |
| --- | ---: | ---: |
| 2020 | 47 | 0 |
| 2021 | 30 | 11 |
| 2022 | 29 | 2 |
| 2023 | 32 | 36 |
| 2024 | 48 | 36 |
| 2025 | 19 | 24 |
| 2026 | 0 | 14 |
| **Total** | **205** | **123** |

La última semana con dengue es 2025-SE22 y la última con leptospirosis,
2026-SE28. No hay casos de 2019, así que los rezagos de casos de 2020-SE01
a 2020-SE04 que apuntan a esas semanas son nulos. Las semanas excluidas y
sus motivos están en la [fecha de corte del MSP](fecha-corte.md).

### Agua imputada

`pct_agua` incluye los valores imputados: cuando se observa menos del 50 %
de la provincia, la semana repite el último valor observado. En el rango de
`features` hay 960 provincia-semanas imputadas. La marca de imputación y el
número de imágenes de Sentinel-1 no forman parte de este conjunto; están en
`/processed/clima`, que comparte la misma clave.

## `/processed/casos`

| Columna | Tipo | Unidad | Descripción | Nulos |
| --- | --- | --- | --- | ---: |
| `provincia_cod` | string | — | Código INEC de dos dígitos | 0 |
| `provincia` | string | — | Nombre normalizado del catálogo | 0 |
| `anio` | int | — | Año epidemiológico CDC (partición) | 0 |
| `semana_epi` | int | — | Semana epidemiológica (partición) | 0 |
| `fecha_inicio` | date | — | Domingo en que empieza la semana | 0 |
| `fecha_fin` | date | — | Sábado en que termina la semana | 0 |
| `casos_dengue` | int | casos | Casos semanales de dengue, si la semana está verificada | 3744 |
| `casos_lepto` | int | casos | Casos semanales de leptospirosis, si la semana está verificada | 5712 |

- **Origen:** filas con estado `ok` de `/raw/msp/tablas/dengue.csv` y
  `/raw/msp/tablas/leptospirosis.csv`.
- **Semanas aceptadas:** cada semana aceptada debe traer las 24 provincias.
  Si no, el trabajo falla.
- **Otros estados:** las filas con otros estados se cuentan en
  `_control.json` y no aportan casos.

## `/processed/clima`

| Columna | Tipo | Unidad | Descripción | Nulos |
| --- | --- | --- | --- | ---: |
| `provincia_cod` | string | — | Código INEC de dos dígitos | 0 |
| `provincia` | string | — | Nombre normalizado del catálogo | 0 |
| `anio` | int | — | Año epidemiológico CDC (partición) | 0 |
| `semana_epi` | int | — | Semana epidemiológica (partición) | 0 |
| `fecha_inicio` | date | — | Domingo en que empieza la semana | 0 |
| `fecha_fin` | date | — | Sábado en que termina la semana | 0 |
| `lluvia_mm` | double | mm | Suma de siete días de lluvia, media provincial ponderada por área | 0 |
| `temp_media` | double | °C | Media de siete días de `temperature_2m_mean`, ponderada por área | 96 |
| `humedad_media` | double | % | Media de siete días de `relative_humidity_2m_mean`, ponderada por área | 96 |
| `pct_agua` | double | % | Agua nueva dividida por el área observada, incluidos los valores imputados | 0 |
| `agua_imputada` | boolean | — | `true` si `pct_agua` repite el último valor observado | 0 |
| `n_imagenes_s1` | int | imágenes | Imágenes de Sentinel-1 de la semana con referencia que tocan la provincia | 0 |

- **Nulos:** las 96 filas nulas de temperatura y humedad son las cuatro
  semanas de 2019, anteriores al periodo descargado de ERA5.
- **Imputación:** `agua_imputada` es `true` en 969 filas.
- **Semanas válidas:** solo aportan valor las semanas `completa` de lluvia y
  clima, con siete días con dato, y las semanas `observada` o `imputada` de
  agua.
- **Número de imágenes:** la unión semanal de agua aumenta con el número de
  imágenes, que es mayor desde la llegada de Sentinel-1C en 2025.
  `n_imagenes_s1` permite filtrar o ajustar ese efecto.

## Controles de calidad

Los trabajos no publican nada si falla alguno de estos controles.

**Entradas:**

- cada archivo coincide con el SHA-256 registrado en el control de su
  ingesta, y también con los bytes cuando el control los registra (las
  tablas del MSP solo registran SHA-256);
- la cabecera es exactamente la esperada y el esquema se lee de forma
  explícita;
- se convierten todas las columnas, también las que no se usan, y el
  trabajo se detiene ante cualquier valor que no se pueda convertir.

**Claves y calendario:**

- código y nombre de provincia coinciden con el catálogo;
- la semana existe en el calendario CDC;
- hay una sola fila por clave;
- las fechas de inicio y fin coinciden con el calendario CDC.

**Rangos:**

| Variable | Valores aceptados |
| --- | --- |
| Lluvia | 0 a 3000 mm por semana |
| Temperatura | −20 a 45 °C |
| Humedad | 0 a 100 % |
| Agua | 0 a 100 % |
| Casos | enteros mayores o iguales a 0 |

La marca de imputación del agua también debe coincidir con su estado.

**Publicación:**

1. Se escribe en una ruta temporal.
2. Se relee lo escrito y se comprueban el esquema, el número de filas, la
   unicidad de las claves y la igualdad exacta con lo calculado.
3. En `features` se recalculan los rezagos con una ventana ordenada por
   semana y se comparan valores y rezagos con lo escrito.
4. `casos` y `clima` se escriben y comprueban juntas antes de reemplazar
   cualquiera de las dos, y comparten un identificador de ejecución.
   `variables.py` no las combina si ese identificador no coincide.
5. Solo entonces cada salida reemplaza a su generación anterior con dos
   cambios de nombre: aparta la anterior y publica la nueva. Si el segundo
   falla, se restituye la anterior. Una ejecución interrumpida entre ambos
   se repara al empezar la siguiente.

## Lectura de ejemplo

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
features = spark.read.parquet("hdfs://namenode:9000/processed/features")
features.filter("anio = 2023 AND semana_epi = 11 AND provincia_cod = '12'").show(vertical=True)
```
