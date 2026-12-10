# Fecha de corte de clima y lluvia

Cada serie ambiental tiene su propio corte, fijado al iniciar su descarga y conservado al reanudarla. Las semanas usan el calendario CDC (domingo a sábado). Una semana sin sus siete días queda sin valor; no se rellena con cero.

## Temperatura y humedad (Open-Meteo, ERA5)

- Corte consultado (UTC): **2026-12-09T15:22:30+00:00**; último día con ambas variables: **2026-12-02**.
- Periodo descargado: 2019-12-29 a 2026-12-02, en días civiles locales (UTC−5 continente, UTC−6 Galápagos).
- Última semana completa: **2026-SE47**.
- Lotes: 44 (432 celdas ERA5), descargados entre 2026-12-09T15:22:46+00:00 y 2026-12-10T01:11:08+00:00 UTC; coste informado por la API: 15 620 llamadas.
- Los meses más recientes pueden proceder de ERA5T, la versión preliminar de ERA5, y pueden revisarse.

| Año | Semanas en el periodo | Completas (24 provincias) | Sin valor |
| --- | --- | --- | --- |
| 2020 | 53 | 53 | — |
| 2021 | 52 | 52 | — |
| 2022 | 52 | 52 | — |
| 2023 | 52 | 52 | — |
| 2024 | 52 | 52 | — |
| 2025 | 53 | 53 | — |
| 2026 | 48 | 47 | SE48 |

## Lluvia (CHIRPS v3.0 final, desagregación rnl)

- Corte fijado (UTC): **2026-12-09T15:26:31+00:00**; último día final publicado: **2026-10-31**.
- Periodo descargado: 2019-12-01 a 2026-10-31, en días UTC; diciembre de 2019 permite los rezagos de 2020-SE1.
- Última semana completa: **2026-SE43**.
- Días descargados: 2527 de 2527; sin archivo publicado: ninguno.
- Recortes leídos entre 2026-12-09T15:26:33+00:00 y 2026-12-09T21:30:05+00:00 UTC.
- Menor fracción del área provincial con dato: 0,9993 (provincia 20); los píxeles sin dato se excluyen de la media.
- Filas de GeoTIFF con bytes de más tras descomprimir: 5 filas en 4 días (2025-08-14, 2025-08-16, 2025-08-19, 2025-08-25), de 2 a 50 bytes; se recortaron a su longitud esperada.
- Los productos preliminares posteriores al corte no se incluyen.

| Año | Semanas en el periodo | Completas (24 provincias) | Sin valor |
| --- | --- | --- | --- |
| 2019 | 4 | 4 | — |
| 2020 | 53 | 53 | — |
| 2021 | 52 | 52 | — |
| 2022 | 52 | 52 | — |
| 2023 | 52 | 52 | — |
| 2024 | 52 | 52 | — |
| 2025 | 53 | 53 | — |
| 2026 | 43 | 43 | — |

## Reproducción

Los controles completos están en `control.json` de `data/clima/` y `data/chirps/` y en sus copias de `/raw/clima` y `/raw/chirps`. Este documento se regenera con:

```bash
python -m ingesta.comun.documentar_corte_clima
```
