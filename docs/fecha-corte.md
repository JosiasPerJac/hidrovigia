# Fecha de corte y cobertura del MSP

- Consulta de fuentes finalizada (UTC): **2026-12-09T13:21:04+00:00**.
- Fecha local de descarga (Ecuador): **2026-12-09**.
- Extracción generada (UTC): **2026-12-09T14:45:19+00:00**.
- Versión del extractor: `ae838a55a3d86f75`.

Las cifras son preliminares. La extracción tiene **cobertura parcial**: conserva solo conteos que pasan los controles; las ausencias no equivalen a cero.

## Fuentes y semana epidemiológica

Se consultan los índices [vectoriales](https://www.salud.gob.ec/gacetas-vectoriales/) y [zoonóticos](https://www.salud.gob.ec/enfermedades-zoonoticas/) del MSP y se conservan los originales y sus SHA-256.

Se mantienen el año y la semana declarados en la gaceta. El calendario de referencia es CDC (domingo a sábado), calculado con epiweeks; 2020 y 2025 tienen SE53. Por ejemplo, 2026-SE14 comprende del 5 al 11 de abril y 2025-SE53 del 28 de diciembre de 2025 al 3 de enero de 2026. La numeración no se obtiene del directorio de subida del archivo.

La cobertura esperada incluye solo semanas terminadas antes de la fecha local de descarga. Una semana parcial o posterior al corte no se clasifica como faltante.

## Cobertura de conteos provinciales

Una semana completa exige 24 provincias con un conteo semanal verificado. Las filas acumuladas sin base consecutiva, las revisiones negativas y las versiones contradictorias no cuentan como casos semanales válidos.

| Enfermedad | Año | Semanas esperadas al corte | Semanas completas (24 provincias) | Filas semanales válidas | Semanas sin cobertura completa |
| --- | --- | --- | --- | --- | --- |
| dengue | 2020 | 53 | 47 | 1128 | 1, 9-10, 25, 28, 53 |
| dengue | 2021 | 52 | 30 | 720 | 1, 4, 14, 17, 21, 26, 30-37, 40-44, 47, 51-52 |
| dengue | 2022 | 52 | 29 | 696 | 1-23 |
| dengue | 2023 | 52 | 32 | 768 | 1, 6, 16, 21-23, 25, 27-28, 35, 43-52 |
| dengue | 2024 | 52 | 48 | 1152 | 1, 3, 7, 14 |
| dengue | 2025 | 53 | 19 | 456 | 1, 12, 17, 23-53 |
| dengue | 2026 | 48 | 0 | 0 | 1-48 |
| leptospirosis | 2020 | 53 | 0 | 0 | 1-53 |
| leptospirosis | 2021 | 52 | 11 | 264 | 1-4, 6, 8-10, 12-13, 15-19, 21-22, 24-27, 29-39, 41-42, 44-49, 51 |
| leptospirosis | 2022 | 52 | 2 | 48 | 1-20, 22-25, 27-52 |
| leptospirosis | 2023 | 52 | 36 | 864 | 1-4, 6-7, 9, 13, 25, 28-30, 38, 40-42 |
| leptospirosis | 2024 | 52 | 36 | 864 | 1, 6-14, 16-19, 22, 31 |
| leptospirosis | 2025 | 53 | 24 | 576 | 1, 18, 23-26, 29-40, 42-52 |
| leptospirosis | 2026 | 48 | 14 | 336 | 1-14, 29-48 |

## Gacetas no descargadas

Estos son los huecos encontrados en los índices consultados, no una prueba de que el MSP nunca haya publicado otros archivos.

| Colección | Año | Estado | Semanas |
| --- | --- | --- | --- |
| vectoriales | 2020 | `sin_enlace_en_indices` | 25 |
| vectoriales | 2021 | `sin_enlace_en_indices` | 17, 35 |
| vectoriales | 2022 | `sin_enlace_en_indices` | 14-15, 22 |
| vectoriales | 2023 | `sin_enlace_en_indices` | 21-23, 28, 35 |
| vectoriales | 2024 | `error_http` | 14 |
| vectoriales | 2025 | `sin_enlace_en_indices` | 25 |
| zoonoticas | 2020 | `sin_enlace_en_indices` | 1, 5, 20, 25 |
| zoonoticas | 2021 | `sin_enlace_en_indices` | 2, 8, 12-13, 15-17, 19, 31, 35 |
| zoonoticas | 2022 | `sin_enlace_en_indices` | 14-15, 22, 34-41 |
| zoonoticas | 2023 | `sin_enlace_en_indices` | 13, 28-30, 38 |
| zoonoticas | 2024 | `sin_enlace_en_indices` | 6-14, 16 |
| zoonoticas | 2026 | `sin_enlace_en_indices` | 48 |

## Motivos de exclusión o revisión

| Resultado por original | PDF |
| --- | --- |
| `formato_no_soportado` | 97 |
| `no_validado` | 180 |
| `ok` | 328 |
| `periodo_indice_discrepante` | 1 |
| `solo_tasas` | 60 |

Periodos con versiones contradictorias: **0**.

Originales excluidos con intervalos de tabla incompatibles: **53**. Originales aceptados con discrepancia entre resumen narrativo y control tabular: **19**.

- `solo_tasas`: la tabla no aporta conteos enteros utilizables. No se invierten tasas con denominadores supuestos.
- `formato_no_soportado`: el extractor no reconoce con seguridad la estructura. No implica que el original carezca de cifras; requiere revisión manual o ampliar el lector.
- `no_validado`: no se verificó la cabecera, las provincias, las celdas o el control nacional. Los detalles y la página están en el informe local.
- Las discrepancias de semana entre cabecera, índice y tabla se conservan como incidencias; no se reasignan casos por el nombre del PDF.
- El intervalo previo debe abarcar desde SE1 hasta la semana inmediatamente anterior. Una suma aritmética correcta no valida un intervalo incompatible.
- Las tasas y los conteos no se mezclan. Para dengue, DCSA, DG y DSSA se suman únicamente cuando sus columnas son conteos.
- Los blancos y provincias omitidas solo se deducen como cero cuando los conteos no negativos ya igualan el control nacional; un residuo positivo no se distribuye.
- Los conteos semanales publicados tienen prioridad. Los acumulados solo se diferencian respecto de la semana anterior del mismo año. Un hueco no se reparte entre sus semanas.
- Una diferencia negativa queda marcada y sin valor semanal; no se recorta a cero. No se usa una gaceta posterior para completar una semana anterior.
- Algunos originales presentan discrepancias entre mapas, tablas o resúmenes. Por ejemplo, leptospirosis 2020-SE26 distribuye de manera distinta el mismo total entre provincias en el mapa y en el desglose por establecimientos. No se fuerza su conciliación.
- El control primario es el total de la tabla provincial. Cuando se reconoce un resumen narrativo para el mismo año y semana, se conservan ambos totales y el fragmento de procedencia. Sus discrepancias quedan registradas, como en dengue 2024-SE26; el contraste narrativo automatizado no cubre todas las redacciones.
- Los casos conservan el alcance de la gaceta original, incluidas sus definiciones y posibles revisiones. La validación numérica no elimina cambios de notificación o subregistro.

## Artefactos y reproducción

Los originales y los datos quedan en el directorio local ignorado `data/msp/` y su copia en HDFS `/raw/msp`. Las tablas no son todavía el conjunto integrado de variables.

- `inventario.json`, `inventario.csv` y `faltantes.csv`: fuentes, etiquetas, estados de descarga y huellas.
- `tablas/dengue.csv` y `tablas/leptospirosis.csv`: observaciones provinciales, método, estado, SHA-256 y página.
- `tablas/control.json` y `tablas/documentos.csv`: cobertura, controles, exclusiones y versiones en conflicto.
- El control vincula la huella exacta del inventario y las tres tablas CSV. La documentación y la carga rechazan generaciones mezcladas, archivos incompletos u originales alterados.
- `carga_hdfs.json`: recibo local con archivos y huellas comprobadas después de leerlos desde HDFS.

```bash
python -m ingesta.msp.extraer_casos --permitir-cobertura-parcial
python -m ingesta.msp.documentar_corte
python -m ingesta.msp.subir_hdfs
```
