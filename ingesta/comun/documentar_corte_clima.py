"""Genera docs/fecha-corte-clima.md a partir de los controles de Open-Meteo y CHIRPS."""

import argparse
import sys
from collections import defaultdict
from pathlib import Path

from ingesta.chirps import chirps
from ingesta.clima import openmeteo
from ingesta.comun.archivos import escribir_bytes, leer_csv
from ingesta.comun.malla import CODIGOS


RAIZ = Path(__file__).resolve().parents[2]


def entero(valor):
    """Entero redondeado con espacio como separador de miles."""
    return f"{valor:,.0f}".replace(",", " ")


def decimal_es(valor, cifras):
    return f"{valor:.{cifras}f}".replace(".", ",")


def resumen_excesos(excesos):
    """Filas de GeoTIFF de CHIRPS que al descomprimirse trajeron bytes de más (se recortan)."""
    if not excesos:
        return "ninguna"
    bytes_ = [n for filas in excesos.values() for n in filas.values()]
    return (f"{len(bytes_)} filas en {len(excesos)} días ({', '.join(sorted(excesos))}), "
            f"de {min(bytes_)} a {max(bytes_)} bytes; se recortaron a su longitud esperada")


def cobertura(ruta_semanal):
    """Por año: semanas que tocan el periodo y semanas completas en las 24 provincias."""
    por_semana = defaultdict(set)
    vistas = defaultdict(set)
    for fila in leer_csv(ruta_semanal):
        clave = (int(fila["anio"]), int(fila["semana_epi"]))
        vistas[clave[0]].add(clave[1])
        if fila["estado"] == "completa":
            por_semana[clave].add(fila["provincia_cod"])
    salida = {}
    for anio in sorted(vistas):
        completas = sorted(s for s in vistas[anio] if por_semana[(anio, s)] == set(CODIGOS))
        incompletas = sorted(vistas[anio] - set(completas))
        salida[anio] = (len(vistas[anio]), len(completas), incompletas)
    return salida


def tabla(cobertura_anual):
    lineas = ["| Año | Semanas en el periodo | Completas (24 provincias) | Sin valor |",
              "| --- | --- | --- | --- |"]
    for anio, (total, completas, incompletas) in cobertura_anual.items():
        texto = ", ".join(f"SE{s:02}" for s in incompletas) or "—"
        lineas.append(f"| {anio} | {total} | {completas} | {texto} |")
    return lineas


def generar(dir_clima, dir_chirps):
    clima = openmeteo.validar_control(dir_clima)
    lluvia = chirps.validar_control(dir_chirps)
    uc, ul = clima["periodo"]["ultima_semana_completa"], lluvia["periodo"]["ultima_semana_completa"]
    sondeo = clima["descarga"].get("sondeo_corte") or {}
    fraccion = lluvia["controles"]["fraccion_area_minima"]
    menor = min(fraccion, key=lambda c: fraccion[c])
    sin_archivo = lluvia["controles"]["dias_sin_archivo"]
    lineas = [
        "# Fecha de corte de clima y lluvia", "",
        "Cada serie ambiental tiene su propio corte, fijado al iniciar su descarga y conservado al reanudarla. "
        "Las semanas usan el calendario CDC (domingo a sábado). Una semana sin sus siete días queda sin valor; "
        "no se rellena con cero.", "",
        "## Temperatura y humedad (Open-Meteo, ERA5)", "",
        f"- Corte consultado (UTC): **{sondeo.get('consultado_utc', 'fijado manualmente')}**; "
        f"último día con ambas variables: **{clima['periodo']['fin']}**.",
        f"- Periodo descargado: {clima['periodo']['inicio']} a {clima['periodo']['fin']}, en días civiles locales "
        "(UTC−5 continente, UTC−6 Galápagos).",
        f"- Última semana completa: **{uc['anio']}-SE{uc['semana_epi']:02}**.",
        f"- Lotes: {clima['descarga']['lotes']} ({clima['malla']['celdas']} celdas ERA5), descargados entre "
        f"{clima['descarga']['primer_lote_utc']} y {clima['descarga']['ultimo_lote_utc']} UTC; "
        f"coste informado por la API: {entero(clima['descarga']['coste_total'])} llamadas.",
        "- Los meses más recientes pueden proceder de ERA5T, la versión preliminar de ERA5, y pueden revisarse.",
        "",
        *tabla(cobertura(dir_clima / "clima_semanal.csv")), "",
        "## Lluvia (CHIRPS v3.0 final, desagregación rnl)", "",
        f"- Corte fijado (UTC): **{lluvia['descarga']['corte_fijado_utc']}**; último día final publicado: "
        f"**{lluvia['periodo']['fin']}**.",
        f"- Periodo descargado: {lluvia['periodo']['inicio']} a {lluvia['periodo']['fin']}, en días UTC; "
        "diciembre de 2019 permite los rezagos de 2020-SE1.",
        f"- Última semana completa: **{ul['anio']}-SE{ul['semana_epi']:02}**.",
        f"- Días descargados: {lluvia['controles']['dias_descargados']} de {lluvia['controles']['dias']}; "
        f"sin archivo publicado: {', '.join(sin_archivo) if sin_archivo else 'ninguno'}.",
        f"- Recortes leídos entre {lluvia['descarga']['primer_dia_descargado_utc']} y "
        f"{lluvia['descarga']['ultimo_dia_descargado_utc']} UTC.",
        f"- Menor fracción del área provincial con dato: {decimal_es(fraccion[menor], 4)} (provincia {menor}); "
        "los píxeles sin dato se excluyen de la media.",
        "- Filas de GeoTIFF con bytes de más tras descomprimir: "
        f"{resumen_excesos(lluvia['controles'].get('filas_con_bytes_de_mas', {}))}.",
        "- Los productos preliminares posteriores al corte no se incluyen.",
        "",
        *tabla(cobertura(dir_chirps / "lluvia_semanal.csv")), "",
        "## Reproducción", "",
        "Los controles completos están en `control.json` de `data/clima/` y `data/chirps/` y en sus copias de "
        "`/raw/clima` y `/raw/chirps`. Este documento se regenera con:", "",
        "```bash",
        "python -m ingesta.comun.documentar_corte_clima",
        "```", "",
    ]
    return "\n".join(lineas)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clima", type=Path, default=RAIZ / "data/clima")
    parser.add_argument("--chirps", type=Path, default=RAIZ / "data/chirps")
    parser.add_argument("--salida", type=Path, default=RAIZ / "docs/fecha-corte-clima.md")
    args = parser.parse_args(argv)
    try:
        escribir_bytes(args.salida, generar(args.clima, args.chirps).encode("utf-8"))
    except (OSError, ValueError, KeyError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    print(f"Documento generado: {args.salida}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
