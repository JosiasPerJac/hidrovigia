# Fecha de corte de agua estancada (Sentinel-1)

El porcentaje del área provincial con agua nueva se calcula con Sentinel-1 GRD (polarización VH) en Google Earth Engine, por provincia y semana epidemiológica CDC (domingo a sábado, hora de Ecuador continental). Este documento resume el corte, la cobertura, el resultado y las limitaciones.

## Corte

- Corte fijado (UTC): **2026-12-09T19:47:39+00:00**; última adquisición disponible: **2026-12-08** (hora de Ecuador continental). Se dejan 4 días de margen para que Earth Engine termine de ingerir las imágenes recientes.
- Periodo: 2019-12-01 a 2026-12-05. Última semana completa: **2026-SE48**. Las semanas de diciembre de 2019 permiten los rezagos de 2020-SE1.
- Referencias: 97 medianas anuales por órbita relativa y pasada.
- Provincia-semanas con imágenes excluidas por falta de referencia: ninguna.
- Consumo medido en Earth Engine: 114,5 EECU-h, incluidas tareas fallidas o repetidas.
- Atribución: contiene datos modificados de Copernicus Sentinel (2017–2026), procesados en Google Earth Engine.

## Método

- Malla de 0,0009° (unos 100 m) en EPSG:4326.
- Referencia de cada imagen: mediana de la misma órbita relativa y pasada en el año calendario anterior más reciente con al menos 10 imágenes, guardada como asset en dB × 100.
- Agua nueva: VH de la imagen / VH de referencia > 1,25 y VH de la imagen menor que el de referencia, ambos en dB.
- Se excluyen el agua permanente (JRC Global Surface Water, estacionalidad ≥ 10 meses), las pendientes ≥ 5° (HydroSHEDS) y las manchas de menos de 8 píxeles conectados.
- Cada semana combina todas sus imágenes: un píxel es agua si lo es en alguna imagen y está observado si alguna lo cubre con referencia.
- `pct_agua` = área con agua / área observada × 100. Si se observa menos del 50 % de la provincia, la semana repite el último valor observado y queda con `agua_imputada=true`, `semana_origen` y `semanas_desde_observacion`. Antes de la primera observación queda sin valor (`sin_observacion`).

## Cobertura por año (provincia-semanas)

| Año | Semanas | Observadas | Imputadas | Sin observación previa | Imágenes por provincia y semana |
| --- | --- | --- | --- | --- | --- |
| 2019 | 4 | 87 | 9 | 0 | 3,9 |
| 2020 | 53 | 1165 | 107 | 0 | 3,9 |
| 2021 | 52 | 1139 | 109 | 0 | 4,1 |
| 2022 | 52 | 971 | 277 | 0 | 2,5 |
| 2023 | 52 | 1047 | 201 | 0 | 3,0 |
| 2024 | 52 | 1052 | 196 | 0 | 3,0 |
| 2025 | 53 | 1214 | 58 | 0 | 5,3 |
| 2026 | 48 | 1138 | 14 | 0 | 6,6 |

## Resultado por provincia

Porcentaje semanal del área observada con agua nueva, incluidas las semanas imputadas.

| Código | Provincia | Mediana (%) | P95 (%) | Máximo (%) | Semana del máximo | Semanas imputadas | Mayor racha imputada |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 01 | AZUAY | 0,00 | 0,02 | 0,19 | 2026-SE22 | 30 | 4 |
| 02 | BOLIVAR | 0,00 | 0,04 | 0,12 | 2020-SE49 | 58 | 1 |
| 03 | CANAR | 0,06 | 0,81 | 1,99 | 2024-SE49 | 14 | 1 |
| 04 | CARCHI | 0,00 | 0,05 | 0,13 | 2026-SE45 | 56 | 1 |
| 05 | COTOPAXI | 0,07 | 0,40 | 0,76 | 2026-SE36 | 58 | 1 |
| 06 | CHIMBORAZO | 0,00 | 0,13 | 0,28 | 2026-SE35 | 36 | 1 |
| 07 | EL ORO | 0,10 | 0,55 | 3,54 | 2026-SE22 | 32 | 8 |
| 08 | ESMERALDAS | 0,04 | 0,28 | 1,61 | 2026-SE04 | 59 | 1 |
| 09 | GUAYAS | 2,14 | 6,95 | 12,24 | 2020-SE49 | 58 | 1 |
| 10 | IMBABURA | 0,01 | 0,12 | 0,31 | 2023-SE40 | 4 | 1 |
| 11 | LOJA | 0,00 | 0,04 | 0,12 | 2024-SE49 | 59 | 8 |
| 12 | LOS RIOS | 2,26 | 11,25 | 22,75 | 2020-SE49 | 58 | 1 |
| 13 | MANABI | 0,10 | 0,85 | 2,10 | 2020-SE49 | 58 | 1 |
| 14 | MORONA SANTIAGO | 0,01 | 0,06 | 0,29 | 2020-SE06 | 10 | 1 |
| 15 | NAPO | 0,01 | 0,03 | 0,12 | 2026-SE42 | 56 | 2 |
| 16 | PASTAZA | 0,00 | 0,02 | 0,46 | 2023-SE35 | 8 | 1 |
| 17 | PICHINCHA | 0,02 | 0,11 | 0,64 | 2026-SE04 | 0 | 0 |
| 18 | TUNGURAHUA | 0,01 | 0,11 | 0,26 | 2026-SE22 | 14 | 1 |
| 19 | ZAMORA CHINCHIPE | 0,01 | 0,04 | 0,14 | 2026-SE22 | 55 | 8 |
| 20 | GALAPAGOS | 0,00 | 0,07 | 0,18 | 2024-SE48 | 78 | 3 |
| 21 | SUCUMBIOS | 0,02 | 0,07 | 0,66 | 2024-SE38 | 7 | 1 |
| 22 | ORELLANA | 0,03 | 0,13 | 1,30 | 2026-SE42 | 48 | 10 |
| 23 | SANTO DOMINGO DE LOS TSACHILAS | 0,15 | 0,57 | 1,33 | 2022-SE48 | 58 | 1 |
| 24 | SANTA ELENA | 0,28 | 2,23 | 3,77 | 2022-SE50 | 57 | 2 |

## Limitaciones

- El cociente detecta descensos fuertes de la retrodispersión respecto a la referencia. Además de inundaciones, marca arrozales inundados, piscinas acuícolas y salinas que se llenan después de la referencia, y suelo desnudo, liso y seco. Los máximos de noviembre y diciembre en las provincias arroceras de la Costa son compatibles con la inundación de arrozales al inicio de la siembra; el método no los distingue de una inundación.
- Las semanas con más imágenes tienden a mostrar más agua, porque la semana es la unión de sus imágenes. El número de imágenes cambia con la constelación: dos satélites hasta diciembre de 2021, uno entre 2022 y 2024 y la incorporación de Sentinel-1C en 2025. `n_imagenes` se conserva para poder ajustarlo.
- La resolución de 100 m y la conectividad mínima omiten charcos y cuerpos de agua pequeños. El radar no detecta bien el agua bajo vegetación densa ni entre edificios.
- El área observada incluye las pendientes y el agua permanente, donde no se admite agua nueva; en las provincias de montaña el porcentaje queda diluido.
- Un valor imputado repite el último observado; no es una observación de esa semana.
- La huella del método identifica los parámetros, no el código que corre en Earth Engine. Si se cambia ese cálculo con los mismos parámetros, hay que mover los assets anteriores antes de exportar de nuevo.

## Reproducción

Los controles completos están en `data/sentinel/control.json` y en su copia de `/raw/sentinel`. Este documento se regenera, después de procesar, con:

```bash
python -m ingesta.sentinel.documentar_corte
```
