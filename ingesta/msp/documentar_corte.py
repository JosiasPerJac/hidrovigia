"""Genera la fecha de corte y la cobertura a partir de los artefactos de ingesta."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from epiweeks import Week, Year
from filelock import FileLock, Timeout as BloqueoOcupado

from ingesta.msp.conteos import PROVINCIAS
from ingesta.msp.artefactos import validar_artefactos


RAIZ=Path(__file__).resolve().parents[2]


def resumir_semanas(filas):
    semanas=defaultdict(list)
    for fila in filas:
        semanas[int(fila["semana_epi"])].append(fila)
    completas=[]
    for semana,grupo in semanas.items():
        if (len(grupo)==24 and {f["provincia_cod"] for f in grupo}==set(PROVINCIAS)
                and all(f["estado"]=="ok" for f in grupo)):
            completas.append(semana)
    return {"semanas_completas":sorted(completas),
            "filas_validas":sum(f["estado"]=="ok" for f in filas)}


def rangos(valores):
    valores=sorted(set(valores))
    grupos=[]
    for valor in valores:
        if grupos and valor==grupos[-1][-1]+1:
            grupos[-1].append(valor)
        else:
            grupos.append([valor])
    return ", ".join(str(g[0]) if len(g)==1 else f"{g[0]}-{g[-1]}" for g in grupos) or "ninguna"


def _ejecutar(directorio,destino):
    directorio=Path(directorio)
    inventario,control=validar_artefactos(directorio)
    if control["anios"]!=list(range(2020,2027)):
        raise ValueError("La fecha de corte del proyecto requiere ejecutar todos los años 2020-2026")
    corte=datetime.fromisoformat(inventario["finalizado_utc"]).astimezone(ZoneInfo("America/Guayaquil")).date()
    filas=[]
    for enfermedad in ("dengue","leptospirosis"):
        with (directorio/f"tablas/{enfermedad}.csv").open(encoding="utf-8") as entrada:
            filas.extend(csv.DictReader(entrada))
    lineas=["# Fecha de corte y cobertura del MSP", "",
            f"- Consulta de fuentes finalizada (UTC): **{inventario['finalizado_utc']}**.",
            f"- Fecha local de descarga (Ecuador): **{corte.isoformat()}**.",
            f"- Extracción generada (UTC): **{control['generado_utc']}**.",
            f"- Versión del extractor: `{control['version_extractor']}`.", "",
            "Las cifras son preliminares. La extracción tiene **cobertura parcial**: conserva solo conteos que pasan los controles; las ausencias no equivalen a cero.","",
            "## Fuentes y semana epidemiológica", "",
            "Se consultan los índices [vectoriales](https://www.salud.gob.ec/gacetas-vectoriales/) y [zoonóticos](https://www.salud.gob.ec/enfermedades-zoonoticas/) del MSP y se conservan los originales y sus SHA-256.","",
            "Se mantienen el año y la semana declarados en la gaceta. El calendario de referencia es CDC (domingo a sábado), calculado con epiweeks; 2020 y 2025 tienen SE53. Por ejemplo, 2026-SE14 comprende del 5 al 11 de abril y 2025-SE53 del 28 de diciembre de 2025 al 3 de enero de 2026. La numeración no se obtiene del directorio de subida del archivo.","",
            "La cobertura esperada incluye solo semanas terminadas antes de la fecha local de descarga. Una semana parcial o posterior al corte no se clasifica como faltante.","",
            "## Cobertura de conteos provinciales", "",
            "Una semana completa exige 24 provincias con un conteo semanal verificado. Las filas acumuladas sin base consecutiva, las revisiones negativas y las versiones contradictorias no cuentan como casos semanales válidos.","",
            "| Enfermedad | Año | Semanas esperadas al corte | Semanas completas (24 provincias) | Filas semanales válidas | Semanas sin cobertura completa |",
            "| --- | --- | --- | --- | --- | --- |"]
    for enfermedad in ("dengue","leptospirosis"):
        for anio in range(2020,2027):
            esperadas={s for s in range(1,Year(anio).totalweeks()+1) if Week(anio,s).enddate()<corte}
            fs=[f for f in filas if f["enfermedad"]==enfermedad and int(f["anio"])==anio]
            resumen=resumir_semanas(fs)
            completas=set(resumen["semanas_completas"])&esperadas
            lineas.append(f"| {enfermedad} | {anio} | {len(esperadas)} | {len(completas)} | {resumen['filas_validas']} | {rangos(esperadas-completas)} |")
    lineas += ["", "## Gacetas no descargadas", "",
               "Estos son los huecos encontrados en los índices consultados, no una prueba de que el MSP nunca haya publicado otros archivos.","",
               "| Colección | Año | Estado | Semanas |", "| --- | --- | --- | --- |"]
    faltantes=defaultdict(list)
    for f in inventario["gacetas"]:
        if f["estado"]!="descargado" and f.get("semana_epi"):
            faltantes[(f["serie"],f["anio"],f["estado"])].append(f["semana_epi"])
    for (serie,anio,estado),semanas in sorted(faltantes.items()):
        lineas.append(f"| {serie} | {anio} | `{estado}` | {rangos(semanas)} |")
    lineas += ["", "## Motivos de exclusión o revisión", "",
               "| Resultado por original | PDF |", "| --- | --- |"]
    for estado,n in sorted(Counter(d["estado"] for d in control["documentos"]).items()):
        lineas.append(f"| `{estado}` | {n} |")
    intervalos=sum(any(i.get('estado')=='intervalo_tabla_discrepante' for i in d.get('incidencias',[])) for d in control['documentos'] if d['estado']!='ok')
    discrepancias=sum(any(i['estado']=='total_narrativo_discrepante' for i in d.get('controles_narrativos',[])) for d in control['documentos'] if d['estado']=='ok')
    lineas += ["", f"Periodos con versiones contradictorias: **{len(control['conflictos'])}**.", "",
               f"Originales excluidos con intervalos de tabla incompatibles: **{intervalos}**. Originales aceptados con discrepancia entre resumen narrativo y control tabular: **{discrepancias}**.","",
               "- `solo_tasas`: la tabla no aporta conteos enteros utilizables. No se invierten tasas con denominadores supuestos.",
               "- `formato_no_soportado`: el extractor no reconoce con seguridad la estructura. No implica que el original carezca de cifras; requiere revisión manual o ampliar el lector.",
               "- `no_validado`: no se verificó la cabecera, las provincias, las celdas o el control nacional. Los detalles y la página están en el informe local.",
               "- Las discrepancias de semana entre cabecera, índice y tabla se conservan como incidencias; no se reasignan casos por el nombre del PDF.",
               "- El intervalo previo debe abarcar desde SE1 hasta la semana inmediatamente anterior. Una suma aritmética correcta no valida un intervalo incompatible.",
               "- Las tasas y los conteos no se mezclan. Para dengue, DCSA, DG y DSSA se suman únicamente cuando sus columnas son conteos.",
               "- Los blancos y provincias omitidas solo se deducen como cero cuando los conteos no negativos ya igualan el control nacional; un residuo positivo no se distribuye.",
               "- Los conteos semanales publicados tienen prioridad. Los acumulados solo se diferencian respecto de la semana anterior del mismo año. Un hueco no se reparte entre sus semanas.",
               "- Una diferencia negativa queda marcada y sin valor semanal; no se recorta a cero. No se usa una gaceta posterior para completar una semana anterior.",
               "- Algunos originales presentan discrepancias entre mapas, tablas o resúmenes. Por ejemplo, leptospirosis 2020-SE26 distribuye de manera distinta el mismo total entre provincias en el mapa y en el desglose por establecimientos. No se fuerza su conciliación.",
               "- El control primario es el total de la tabla provincial. Cuando se reconoce un resumen narrativo para el mismo año y semana, se conservan ambos totales y el fragmento de procedencia. Sus discrepancias quedan registradas, como en dengue 2024-SE26; el contraste narrativo automatizado no cubre todas las redacciones.",
               "- Los casos conservan el alcance de la gaceta original, incluidas sus definiciones y posibles revisiones. La validación numérica no elimina cambios de notificación o subregistro.","",
               "## Artefactos y reproducción", "",
               "Los originales y los datos quedan en el directorio local ignorado `data/msp/` y su copia en HDFS `/raw/msp`. Las tablas no son todavía el conjunto integrado de variables.","",
               "- `inventario.json`, `inventario.csv` y `faltantes.csv`: fuentes, etiquetas, estados de descarga y huellas.",
               "- `tablas/dengue.csv` y `tablas/leptospirosis.csv`: observaciones provinciales, método, estado, SHA-256 y página.",
               "- `tablas/control.json` y `tablas/documentos.csv`: cobertura, controles, exclusiones y versiones en conflicto.",
               "- El control vincula la huella exacta del inventario y las tres tablas CSV. La documentación y la carga rechazan generaciones mezcladas, archivos incompletos u originales alterados.",
               "- `carga_hdfs.json`: recibo local con archivos y huellas comprobadas después de leerlos desde HDFS.","",
               "```bash", "python -m ingesta.msp.extraer_casos --permitir-cobertura-parcial", "python -m ingesta.msp.documentar_corte", "python -m ingesta.msp.subir_hdfs", "```", ""]
    destino=Path(destino)
    destino.parent.mkdir(parents=True,exist_ok=True)
    destino.write_text("\n".join(lineas),encoding="utf-8")
    return destino


def ejecutar(directorio,destino):
    with FileLock(Path(directorio)/'.descarga.lock',timeout=0):
        return _ejecutar(directorio,destino)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directorio",type=Path,default=RAIZ/"data/msp")
    parser.add_argument("--salida",type=Path,default=RAIZ/"docs/fecha-corte.md")
    args=parser.parse_args()
    try:
        print(ejecutar(args.directorio,args.salida))
    except (OSError,ValueError,KeyError,BloqueoOcupado) as error:
        parser.exit(1,f"Error: {error}\n")


if __name__=="__main__":
    main()
