"""Genera docs/fecha-corte-sentinel.md a partir del control de la ingesta de Sentinel-1."""

import argparse
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path

from ingesta.comun.archivos import escribir_bytes, leer_csv
from ingesta.sentinel.sentinel import RAIZ, etiqueta, validar_control

def decimal_es(valor, cifras):
    return f"{valor:.{cifras}f}".replace(".", ",")


def minuscula(texto):
    return texto[:1].lower() + texto[1:]


def excluidas(filas):
    """Provincia-semanas del periodo con imágenes descartadas por no tener referencia."""
    conteos = [int(f["n_imagenes_sin_referencia"]) for f in filas if int(f["n_imagenes_sin_referencia"]) > 0]
    if not conteos:
        return "ninguna"
    return f"{len(conteos)} (hasta {max(conteos)} imágenes en una provincia-semana)"


def percentil(valores, fraccion):
    """Percentil por rango más cercano."""
    ordenados = sorted(valores)
    return ordenados[max(math.ceil(fraccion * len(ordenados)) - 1, 0)]


def cobertura_anual(filas):
    lineas = ["| Año | Semanas | Observadas | Imputadas | Sin observación previa | Imágenes por provincia y semana |",
              "| --- | --- | --- | --- | --- | --- |"]
    por_anio = defaultdict(list)
    for fila in filas:
        por_anio[int(fila["anio"])].append(fila)
    for anio, grupo in sorted(por_anio.items()):
        estados = defaultdict(int)
        for fila in grupo:
            estados[fila["estado"]] += 1
        semanas = len({fila["semana_epi"] for fila in grupo})
        imagenes = statistics.mean(int(fila["n_imagenes"]) for fila in grupo)
        lineas.append(f"| {anio} | {semanas} | {estados['observada']} | {estados['imputada']} | "
                      f"{estados['sin_observacion']} | {decimal_es(imagenes, 1)} |")
    return lineas


def resumen_provincial(filas):
    lineas = ["| Código | Provincia | Mediana (%) | P95 (%) | Máximo (%) | Semana del máximo | Semanas imputadas | "
              "Mayor racha imputada |",
              "| --- | --- | --- | --- | --- | --- | --- | --- |"]
    por_provincia = defaultdict(list)
    for fila in filas:
        por_provincia[(fila["provincia_cod"], fila["provincia"])].append(fila)
    for (cod, nombre), grupo in sorted(por_provincia.items()):
        con_valor = [f for f in grupo if f["pct_agua"] != ""]
        imputadas = sum(f["agua_imputada"] == "true" for f in grupo)
        racha = max((int(f["semanas_desde_observacion"]) for f in grupo if f["semanas_desde_observacion"]),
                    default=0)
        if not con_valor:
            lineas.append(f"| {cod} | {nombre} | — | — | — | — | {imputadas} | {racha} |")
            continue
        valores = [float(f["pct_agua"]) for f in con_valor]
        maximo = max(con_valor, key=lambda f: float(f["pct_agua"]))
        semana_max = (etiqueta(int(maximo["anio"]), int(maximo["semana_epi"]))
                      if float(maximo["pct_agua"]) > 0 else "—")
        lineas.append(f"| {cod} | {nombre} | {decimal_es(statistics.median(valores), 2)} | "
                      f"{decimal_es(percentil(valores, 0.95), 2)} | {decimal_es(max(valores), 2)} | {semana_max} | "
                      f"{imputadas} | {racha} |")
    return lineas


def generar(directorio):
    control = validar_control(directorio)
    filas = leer_csv(directorio / "agua_semanal.csv")
    corte, periodo, metodo = control["corte"], control["periodo"], control["metodo"]
    ultima = periodo["ultima_semana_completa"]
    ee = control["earth_engine"]
    lineas = [
        "# Fecha de corte de agua estancada (Sentinel-1)", "",
        "El porcentaje del área provincial con agua nueva se calcula con Sentinel-1 GRD (polarización VH) en "
        "Google Earth Engine, por provincia y semana epidemiológica CDC (domingo a sábado, hora de Ecuador continental). "
        "Este documento resume el corte, la cobertura, el resultado y las limitaciones.", "",
        "## Corte", "",
        f"- Corte fijado (UTC): **{corte['fijado_utc']}**; última adquisición disponible: "
        f"**{corte['ultima_adquisicion_local']}** (hora de Ecuador continental). Se dejan {corte['retraso_dias']} días de "
        "margen para que Earth Engine termine de ingerir las imágenes recientes.",
        f"- Periodo: {periodo['inicio']} a {periodo['fin']}. Última semana completa: "
        f"**{etiqueta(ultima['anio'], ultima['semana_epi'])}**. Las semanas de diciembre de 2019 permiten los "
        "rezagos de 2020-SE1.",
        f"- Referencias: {ee['referencias']} medianas anuales por órbita relativa y pasada.",
        f"- Provincia-semanas con imágenes excluidas por falta de referencia: {excluidas(filas)}.",
        f"- Consumo medido en Earth Engine: {decimal_es(ee['eecu_horas_medidas'], 1)} EECU-h, incluidas tareas "
        "fallidas o repetidas.",
        f"- Atribución: {minuscula(control['fuente']['atribucion'])}, procesados en Google Earth Engine.", "",
        "## Método", "",
        f"- Malla de {decimal_es(metodo['malla']['transformacion'][0], 4)}° (unos 100 m) en EPSG:4326.",
        "- Referencia de cada imagen: mediana de la misma órbita relativa y pasada en el año calendario anterior "
        f"más reciente con al menos {metodo['min_imagenes_referencia']} imágenes, guardada como asset en dB × 100.",
        f"- Agua nueva: VH de la imagen / VH de referencia > {decimal_es(metodo['umbral_cociente'], 2)} y VH de "
        "la imagen menor que el de referencia, ambos en dB.",
        f"- Se excluyen el agua permanente (JRC Global Surface Water, estacionalidad ≥ "
        f"{metodo['estacionalidad_permanente']} meses), las pendientes ≥ {metodo['pendiente_max_grados']}° "
        f"(HydroSHEDS) y las manchas de menos de {metodo['min_pixeles_conectados']} píxeles conectados.",
        "- Cada semana combina todas sus imágenes: un píxel es agua si lo es en alguna imagen y está "
        "observado si alguna lo cubre con referencia.",
        f"- `pct_agua` = área con agua / área observada × 100. Si se observa menos del "
        f"{decimal_es(metodo['cobertura_minima'] * 100, 0)} % de la provincia, la semana repite el último valor "
        "observado y queda con `agua_imputada=true`, `semana_origen` y `semanas_desde_observacion`. Antes de la "
        "primera observación queda sin valor (`sin_observacion`).", "",
        "## Cobertura por año (provincia-semanas)", "",
        *cobertura_anual(filas), "",
        "## Resultado por provincia", "",
        "Porcentaje semanal del área observada con agua nueva, incluidas las semanas imputadas.", "",
        *resumen_provincial(filas), "",
        "## Limitaciones", "",
        "- El cociente detecta descensos fuertes de la retrodispersión respecto a la referencia. Además de "
        "inundaciones, marca arrozales inundados, piscinas acuícolas y salinas que se llenan después de la "
        "referencia, y suelo desnudo, liso y seco. Los máximos de noviembre y diciembre en las provincias "
        "arroceras de la Costa son compatibles con la inundación de arrozales al inicio de la siembra; el método "
        "no los distingue de una inundación.",
        "- Las semanas con más imágenes tienden a mostrar más agua, porque la semana es la unión de sus "
        "imágenes. El número de imágenes cambia con la constelación: dos satélites hasta diciembre de 2021, "
        "uno entre 2022 y 2024 y la incorporación de Sentinel-1C en 2025. `n_imagenes` se conserva para "
        "poder ajustarlo.",
        "- La resolución de 100 m y la conectividad mínima omiten charcos y cuerpos de agua pequeños. El radar "
        "no detecta bien el agua bajo vegetación densa ni entre edificios.",
        "- El área observada incluye las pendientes y el agua permanente, donde no se admite agua nueva; en las "
        "provincias de montaña el porcentaje queda diluido.",
        "- Un valor imputado repite el último observado; no es una observación de esa semana.",
        "- La huella del método identifica los parámetros, no el código que corre en Earth Engine. Si se cambia "
        "ese cálculo con los mismos parámetros, hay que mover los assets anteriores antes de exportar de nuevo.",
        "",
        "## Reproducción", "",
        "Los controles completos están en `data/sentinel/control.json` y en su copia de `/raw/sentinel`. "
        "Este documento se regenera, después de procesar, con:", "",
        "```bash",
        "python -m ingesta.sentinel.documentar_corte",
        "```", "",
    ]
    return "\n".join(lineas)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directorio", type=Path, default=RAIZ / "data/sentinel")
    parser.add_argument("--salida", type=Path, default=RAIZ / "docs/fecha-corte-sentinel.md")
    args = parser.parse_args(argv)
    try:
        escribir_bytes(args.salida, generar(args.directorio).encode("utf-8"))
    except (OSError, ValueError, KeyError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    print(f"Documento generado: {args.salida}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
