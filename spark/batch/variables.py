"""Calcula /processed/features (contrato de datos) desde /processed/casos, /processed/clima y el catálogo.

Cada fila provincia × semana usa solo información de esa semana y de semanas anteriores: los rezagos
se toman de la semana CDC exacta (índice absoluto − k), así cruzan el cambio de año y la SE53, y el
agua imputada repite el último valor observado.
Los casos y sus rezagos quedan nulos en las semanas sin semanal verificado del MSP; lluvia,
temperatura, humedad, agua y densidad deben tener valor en todo el rango o el trabajo falla.

Uso dentro del contenedor (ver spark/batch/ejecutar.sh):
    spark-submit variables.py [--raw /raw] [--processed /processed] [--desde 2020-SE01] [--hasta 2026-SE43]
"""

import argparse
import json
from functools import reduce
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import calendario
from comun import (CLAVES, N_PROVINCIAS, ErrorDatos, comprobar_tabla, contar_nulos, crear_rejilla, etiqueta,
                   exigir_ninguna, leer_catalogo, leer_json, publicar, version_codigo)

DESDE, HASTA = "2020-SE01", "2026-SE43"
REZAGOS = range(1, 5)
CON_REZAGO = {"casos_dengue": "casos_dengue_lag", "casos_lepto": "casos_lepto_lag", "lluvia_mm": "lluvia_lag"}
CONTRATO = ([("provincia_cod", "string"), ("provincia", "string"), ("anio", "int"), ("semana_epi", "int"),
             ("casos_dengue", "int"), ("casos_lepto", "int")]
            + [(f"casos_dengue_lag{k}", "int") for k in REZAGOS]
            + [(f"casos_lepto_lag{k}", "int") for k in REZAGOS]
            + [("lluvia_mm", "double")] + [(f"lluvia_lag{k}", "double") for k in REZAGOS]
            + [("pct_agua", "double"), ("temp_media", "double"), ("humedad_media", "double"),
               ("densidad_pob", "double")])
OBLIGATORIAS = (["lluvia_mm"] + [f"lluvia_lag{k}" for k in REZAGOS]
                + ["pct_agua", "temp_media", "humedad_media", "densidad_pob"])
VALORES = ["casos_dengue", "casos_lepto", "lluvia_mm", "pct_agua", "temp_media", "humedad_media"]


def fuente_semanal(rejilla, casos, clima):
    """Rejilla (incluidas las semanas de antecedentes) con los valores de casos y clima de cada semana."""
    return (rejilla.join(casos.select(*CLAVES, "casos_dengue", "casos_lepto"), CLAVES, "left")
            .join(clima.select(*CLAVES, "lluvia_mm", "pct_agua", "temp_media", "humedad_media"), CLAVES, "left"))


def comprobar_cobertura(rejilla, df, nombre):
    exigir_ninguna(df.groupBy(*CLAVES).count().filter(F.col("count") > 1), f"{nombre} tiene claves repetidas")
    exigir_ninguna(rejilla.select(*CLAVES).join(df.select(*CLAVES), CLAVES, "left_anti").orderBy("anio", "semana_epi"),
                   f"{nombre} no cubre la semana necesaria")


def construir_features(rejilla, casos, clima, catalogo, indice_desde):
    """Variables de cada semana desde `indice_desde`, con rezagos de 1 a 4 semanas por índice absoluto."""
    fuente = fuente_semanal(rejilla, casos, clima)
    salida = fuente.filter(F.col("indice") >= indice_desde)
    for k in REZAGOS:
        previa = fuente.select("provincia_cod", (F.col("indice") + k).alias("indice"),
                               *[F.col(c).alias(f"{prefijo}{k}") for c, prefijo in CON_REZAGO.items()])
        salida = salida.join(previa, ["provincia_cod", "indice"], "left")
    salida = salida.join(catalogo.select("provincia_cod", "densidad_pob"), "provincia_cod", "left")
    return salida.select(*[F.col(n).cast(t).alias(n) for n, t in CONTRATO])


def comprobar_completitud(features):
    faltan = {c: n for c, n in contar_nulos(features, OBLIGATORIAS).items() if n}
    if faltan:
        primera = (features.filter(reduce(lambda a, b: a | b, [F.col(c).isNull() for c in faltan]))
                   .orderBy("anio", "semana_epi", "provincia_cod").first())
        raise ErrorDatos(f"Variables sin valor en el rango {faltan}; primera: "
                         f"{primera.provincia_cod} {etiqueta(primera.anio, primera.semana_epi)}")


def verificar_rezagos(leido, fuente, catalogo):
    """Recalcula los rezagos por otra vía (ventana ordenada por semana) y compara valores y rezagos con lo escrito."""
    ventana = Window.partitionBy("provincia_cod").orderBy("indice")
    esperado = (fuente.select(*CLAVES, *VALORES,
                              *[F.lag(c, k).over(ventana).alias(f"{prefijo}{k}")
                                for c, prefijo in CON_REZAGO.items() for k in REZAGOS])
                .join(catalogo.select("provincia_cod", "densidad_pob"), "provincia_cod"))
    columnas = [n for n, _ in CONTRATO if n not in ("provincia", *CLAVES)]
    unido = leido.alias("l").join(esperado.alias("e"), CLAVES, "inner")
    filas = leido.count()
    if unido.count() != filas:
        raise ErrorDatos("Hay filas escritas fuera de la rejilla de semanas")
    iguales = reduce(lambda a, b: a & b, [F.col(f"l.{c}").eqNullSafe(F.col(f"e.{c}")) for c in columnas])
    exigir_ninguna(unido.filter(~iguales).orderBy("anio", "semana_epi"),
                   "Un valor o rezago no coincide con la semana correspondiente")
    return {"filas_verificadas": filas}


def semanas_con_casos(df):
    return {c: {str(f.anio): f["count"] for f in df.filter(F.col(c).isNotNull()).select("anio", "semana_epi")
                .distinct().groupBy("anio").count().orderBy("anio").collect()}
            for c in ("casos_dengue", "casos_lepto")}


def ejecutar(spark, raw, processed, desde, hasta, n_provincias=N_PROVINCIAS):
    raw, processed = raw.rstrip("/"), processed.rstrip("/")
    provincias, catalogo, fuentes = leer_catalogo(spark, raw, n_provincias)
    entradas, generaciones = {}, {}
    for nombre in ("casos", "clima"):
        control, fuentes[f"processed/{nombre}/_control.json"] = leer_json(spark, f"{processed}/{nombre}/_control.json")
        catalogo_usado = control.get("fuentes", {}).get("geo/catalogo_provincias.csv", {}).get("sha256")
        if catalogo_usado != fuentes["geo/catalogo_provincias.csv"]["sha256"]:
            raise ErrorDatos(f"/processed/{nombre} se generó con otro catálogo de provincias: repetir la integración")
        generaciones[nombre] = {k: control.get(k)
                                for k in ("ejecucion", "generado_utc", "version_codigo", "desde", "hasta")}
        entradas[nombre] = spark.read.parquet(f"{processed}/{nombre}")
    if not generaciones["casos"]["ejecucion"] or generaciones["casos"]["ejecucion"] != generaciones["clima"]["ejecucion"]:
        raise ErrorDatos("/processed/casos y /processed/clima provienen de ejecuciones distintas: repetir la integración")

    semanas = calendario.rango(calendario.desplazar(desde, -max(REZAGOS)), hasta)
    rejilla = crear_rejilla(spark, provincias, semanas).cache()
    for nombre, df in entradas.items():
        comprobar_cobertura(rejilla, df, f"/processed/{nombre}")
    features = construir_features(rejilla, entradas["casos"], entradas["clima"], catalogo,
                                  calendario.indice(*desde)).cache()
    comprobar_completitud(features)
    fuente = fuente_semanal(rejilla, entradas["casos"], entradas["clima"]).cache()
    filas = n_provincias * (len(semanas) - max(REZAGOS))

    def comprobar(leido):
        resumen = comprobar_tabla(leido, features, CONTRATO, filas)
        return dict(resumen, **verificar_rezagos(leido, fuente, catalogo), semanas_con_dato=semanas_con_casos(leido))

    control = {"trabajo": "variables", "version_codigo": version_codigo(*CODIGO),
               "desde": calendario.etiqueta(*desde), "hasta": calendario.etiqueta(*hasta),
               "semanas": len(semanas) - max(REZAGOS), "provincias": n_provincias, "rezagos": list(REZAGOS),
               "fuentes": fuentes, "entradas": generaciones}
    return publicar(spark, features, f"{processed}/features", comprobar, control)


CODIGO = [Path(__file__).with_name(n) for n in ("calendario.py", "comun.py", "variables.py")]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--raw", default="/raw")
    parser.add_argument("--processed", default="/processed")
    parser.add_argument("--desde", default=DESDE, help="primera semana, por ejemplo 2020-SE01")
    parser.add_argument("--hasta", default=HASTA, help="última semana, por ejemplo 2026-SE43")
    args = parser.parse_args(argv)
    desde, hasta = calendario.leer_etiqueta(args.desde), calendario.leer_etiqueta(args.hasta)
    spark = (SparkSession.builder.appName("hidrovigia-variables")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        control = ejecutar(spark, args.raw, args.processed, desde, hasta)
        print(json.dumps({"salida": control["destino"], "filas": control["filas"], "nulos": control["nulos"],
                          "semanas_con_dato": control["semanas_con_dato"]}, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
