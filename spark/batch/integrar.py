"""Integra las tablas semanales de /raw en /processed/casos y /processed/clima.

Lee el catálogo de provincias, los casos del MSP, la lluvia de CHIRPS, la temperatura y humedad de
ERA5 y el agua de Sentinel-1; verifica cada archivo contra el control de su ingesta, valida claves,
semanas CDC, fechas y rangos, y publica dos tablas provincia × semana en Parquet particionado.
Las semanas sin dato válido quedan nulas: nunca se rellenan con cero ni se interpolan.

Uso dentro del contenedor (ver spark/batch/ejecutar.sh):
    spark-submit integrar.py [--raw /raw] [--processed /processed] [--desde 2019-SE49] [--hasta 2026-SE43]
"""

import argparse
import json
import uuid
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DateType, DoubleType, IntegerType, StringType

import calendario
from comun import (CLAVES, N_PROVINCIAS, ErrorDatos, comprobar_huella, comprobar_tabla, crear_rejilla, etiqueta,
                   exigir_ninguna, leer_catalogo, leer_csv, leer_json, publicar_varios, version_codigo)

DESDE, HASTA = "2019-SE49", "2026-SE43"
S, I, D, FE, B = StringType(), IntegerType(), DoubleType(), DateType(), BooleanType()
COLUMNAS_MSP = [("enfermedad", S), ("provincia_cod", S), ("provincia", S), ("anio", I), ("semana_epi", I),
                ("casos_semana", I), ("casos_acumulados", S), ("metodo", S), ("estado", S),
                ("provincia_omitida", S), ("sha256", S), ("pagina", S)]
_SEMANA = [("provincia_cod", S), ("provincia", S), ("anio", I), ("semana_epi", I), ("fecha_inicio", FE),
           ("fecha_fin", FE)]
COLUMNAS_LLUVIA = _SEMANA + [("dias_con_dato", I), ("estado", S), ("lluvia_mm", D)]
COLUMNAS_CLIMA = _SEMANA + [("dias_con_dato", I), ("estado", S), ("temp_media", D), ("humedad_media", D)]
COLUMNAS_AGUA = _SEMANA + [("n_imagenes", I), ("n_imagenes_sin_referencia", I), ("area_km2", D),
                           ("area_observada_km2", D), ("area_agua_km2", D), ("cobertura_pct", D),
                           ("pct_agua_observado", D), ("pct_agua", D), ("agua_imputada", B), ("semana_origen", S),
                           ("semanas_desde_observacion", I), ("estado", S)]
_SALIDA = [("provincia_cod", "string"), ("provincia", "string"), ("anio", "int"), ("semana_epi", "int"),
           ("fecha_inicio", "date"), ("fecha_fin", "date")]
SALIDA_CASOS = _SALIDA + [("casos_dengue", "int"), ("casos_lepto", "int")]
SALIDA_CLIMA = _SALIDA + [("lluvia_mm", "double"), ("temp_media", "double"), ("humedad_media", "double"),
                          ("pct_agua", "double"), ("agua_imputada", "boolean"), ("n_imagenes_s1", "int")]
LLUVIA_MAX_MM = 3000.0  # por semana; muy por encima del máximo plausible en Ecuador
TEMP_RANGO, HUMEDAD_RANGO = (-20.0, 45.0), (0.0, 100.0)


def contar_por(df, columna):
    return {str(f[columna]): f["count"] for f in df.groupBy(columna).count().orderBy(columna).collect()}


def validar_claves(df, nombre, provincias, semanas):
    """Provincias del catálogo, semanas CDC existentes y una fila por clave; cuenta lo que queda fuera del rango."""
    catalogo = {p["provincia_cod"]: p["provincia"] for p in provincias}
    for fila in df.select("provincia_cod", "provincia").distinct().collect():
        if fila.provincia_cod is None or catalogo.get(fila.provincia_cod) != fila.provincia:
            raise ErrorDatos(f"{nombre}: provincia desconocida o con nombre distinto del catálogo: "
                             f"{fila.provincia_cod} {fila.provincia}")
    dentro = {(s["anio"], s["semana_epi"]) for s in semanas}
    primera = (semanas[0]["anio"], semanas[0]["semana_epi"])
    fuera = {"antes": 0, "despues": 0}
    for fila in df.groupBy("anio", "semana_epi").count().collect():
        clave = (fila.anio, fila.semana_epi)
        try:
            calendario.inicio_semana(*clave)
        except (TypeError, ValueError):
            raise ErrorDatos(f"{nombre}: semana inexistente {etiqueta(fila.anio, fila.semana_epi)}") from None
        if clave not in dentro:
            fuera["antes" if clave < primera else "despues"] += fila["count"]
    exigir_ninguna(df.groupBy(*CLAVES).count().filter(F.col("count") > 1), f"{nombre}: claves repetidas")
    return fuera


def validar_fechas(df, nombre, rejilla):
    calendario_df = rejilla.select(*CLAVES, F.col("fecha_inicio").alias("_inicio"), F.col("fecha_fin").alias("_fin"))
    distintas = df.join(calendario_df, CLAVES).filter(
        ~(F.col("fecha_inicio").eqNullSafe(F.col("_inicio")) & F.col("fecha_fin").eqNullSafe(F.col("_fin"))))
    exigir_ninguna(distintas, f"{nombre}: fechas distintas del calendario CDC")


def fuera_de(columna, minimo, maximo):
    return F.col(columna).isNull() | (F.col(columna) < minimo) | (F.col(columna) > maximo)


def casos_msp(df, enfermedad, columna, provincias, semanas):
    """Solo las filas con estado «ok» aportan casos; cada semana aceptada debe traer todas las provincias."""
    exigir_ninguna(df.filter(~F.col("enfermedad").eqNullSafe(enfermedad)), f"{enfermedad}: filas de otra enfermedad")
    estados = contar_por(df, "estado")
    ok = df.filter(F.col("estado") == "ok")
    fuera = validar_claves(ok, enfermedad, provincias, semanas)
    exigir_ninguna(ok.filter(F.col("casos_semana").isNull() | (F.col("casos_semana") < 0)),
                   f"{enfermedad}: casos semanales ausentes o negativos")
    incompletas = (ok.groupBy("anio", "semana_epi").count().filter(F.col("count") != len(provincias))
                   .orderBy("anio", "semana_epi").limit(3).collect())
    if incompletas:
        raise ErrorDatos(f"{enfermedad}: semanas sin las {len(provincias)} provincias: "
                         + ", ".join(etiqueta(f.anio, f.semana_epi) for f in incompletas))
    return ok.select(*CLAVES, F.col("casos_semana").alias(columna)), {"estados": estados, "fuera_de_rango": fuera}


def semanal_completo(df, nombre, provincias, semanas, rejilla):
    """Lluvia y clima: una fila por clave; solo las semanas «completa» con siete días aportan valor."""
    fuera = validar_claves(df, nombre, provincias, semanas)
    validar_fechas(df, nombre, rejilla)
    exigir_ninguna(df.filter((F.col("estado") == "completa") & ~F.col("dias_con_dato").eqNullSafe(7)),
                   f"{nombre}: semana completa sin siete días con dato")
    validos = df.filter(F.col("estado") == "completa")
    return validos, {"estados": contar_por(df, "estado"), "fuera_de_rango": fuera}


def lluvia_semanal(df, provincias, semanas, rejilla):
    validos, resumen = semanal_completo(df, "lluvia", provincias, semanas, rejilla)
    exigir_ninguna(validos.filter(fuera_de("lluvia_mm", 0.0, LLUVIA_MAX_MM)), "lluvia: valores ausentes o fuera de rango")
    return validos.select(*CLAVES, "lluvia_mm"), resumen


def clima_semanal(df, provincias, semanas, rejilla):
    validos, resumen = semanal_completo(df, "clima", provincias, semanas, rejilla)
    exigir_ninguna(validos.filter(fuera_de("temp_media", *TEMP_RANGO) | fuera_de("humedad_media", *HUMEDAD_RANGO)),
                   "clima: valores ausentes o fuera de rango")
    return validos.select(*CLAVES, "temp_media", "humedad_media"), resumen


def agua_semanal(df, provincias, semanas, rejilla):
    """Agua de Sentinel-1: semanas observadas o imputadas (último valor observado), con su marca."""
    fuera = validar_claves(df, "agua", provincias, semanas)
    validar_fechas(df, "agua", rejilla)
    validos = df.filter(F.col("estado").isin("observada", "imputada"))
    exigir_ninguna(validos.filter(fuera_de("pct_agua", 0.0, 100.0)), "agua: valores ausentes o fuera de rango")
    exigir_ninguna(validos.filter(~F.col("agua_imputada").eqNullSafe(F.col("estado") == "imputada")),
                   "agua: marca de imputación incoherente con el estado")
    exigir_ninguna(validos.filter(F.col("n_imagenes").isNull() | (F.col("n_imagenes") < 0)),
                   "agua: número de imágenes ausente o negativo")
    return (validos.select(*CLAVES, "pct_agua", "agua_imputada", F.col("n_imagenes").alias("n_imagenes_s1")),
            {"estados": contar_por(df, "estado"), "fuera_de_rango": fuera})


def unir(rejilla, partes, columnas):
    salida = rejilla
    for parte in partes:
        salida = salida.join(parte, CLAVES, "left")
    return salida.select(*[n for n, _ in columnas])


def semanas_con_dato(df, columnas):
    return {c: {str(f.anio): f["count"] for f in df.filter(F.col(c).isNotNull()).select("anio", "semana_epi")
                .distinct().groupBy("anio").count().orderBy("anio").collect()} for c in columnas}


def _leer(spark, raw, relativa, columnas, esperada, fuentes):
    df, h = leer_csv(spark, f"{raw}/{relativa}", columnas)
    comprobar_huella(relativa, h, esperada)
    fuentes[relativa] = h
    return df


def leer_entradas(spark, raw, fuentes):
    """Tablas semanales de /raw, cada una verificada contra el control de su ingesta."""
    control_msp, fuentes["msp/tablas/control.json"] = leer_json(spark, f"{raw}/msp/tablas/control.json")
    sha_msp = control_msp.get("tablas_sha256", {})
    entradas = {}
    for clave, archivo in (("dengue", "dengue.csv"), ("leptospirosis", "leptospirosis.csv")):
        entradas[clave] = _leer(spark, raw, f"msp/tablas/{archivo}", COLUMNAS_MSP,
                                {"sha256": sha_msp.get(archivo)}, fuentes)
    for clave, carpeta, archivo, columnas in (("lluvia", "chirps", "lluvia_semanal.csv", COLUMNAS_LLUVIA),
                                              ("clima", "clima", "clima_semanal.csv", COLUMNAS_CLIMA),
                                              ("agua", "sentinel", "agua_semanal.csv", COLUMNAS_AGUA)):
        control, fuentes[f"{carpeta}/control.json"] = leer_json(spark, f"{raw}/{carpeta}/control.json")
        entradas[clave] = _leer(spark, raw, f"{carpeta}/{archivo}", columnas,
                                control.get("archivos", {}).get(archivo), fuentes)
    return entradas


def ejecutar(spark, raw, processed, desde, hasta, n_provincias=N_PROVINCIAS):
    raw, processed = raw.rstrip("/"), processed.rstrip("/")
    provincias, _, fuentes = leer_catalogo(spark, raw, n_provincias)
    entradas = leer_entradas(spark, raw, fuentes)
    semanas = calendario.rango(desde, hasta)
    rejilla = crear_rejilla(spark, provincias, semanas).cache()

    # Todas las validaciones se ejecutan antes de publicar cualquier salida.
    dengue, r_dengue = casos_msp(entradas["dengue"], "dengue", "casos_dengue", provincias, semanas)
    lepto, r_lepto = casos_msp(entradas["leptospirosis"], "leptospirosis", "casos_lepto", provincias, semanas)
    lluvia, r_lluvia = lluvia_semanal(entradas["lluvia"], provincias, semanas, rejilla)
    clima, r_clima = clima_semanal(entradas["clima"], provincias, semanas, rejilla)
    agua, r_agua = agua_semanal(entradas["agua"], provincias, semanas, rejilla)

    filas = len(provincias) * len(semanas)
    # La misma ejecución en ambos controles: variables.py exige que casos y clima provengan de ella.
    base = {"trabajo": "integrar", "ejecucion": uuid.uuid4().hex, "version_codigo": version_codigo(*CODIGO),
            "desde": calendario.etiqueta(*desde), "hasta": calendario.etiqueta(*hasta), "semanas": len(semanas),
            "provincias": len(provincias), "fuentes": fuentes}
    casos = unir(rejilla, [dengue, lepto], SALIDA_CASOS).cache()
    clima_salida = unir(rejilla, [lluvia, clima, agua], SALIDA_CLIMA).cache()

    def comprobar_casos(leido):
        resumen = comprobar_tabla(leido, casos, SALIDA_CASOS, filas)
        return dict(resumen, semanas_con_dato=semanas_con_dato(leido, ["casos_dengue", "casos_lepto"]))

    def comprobar_clima(leido):
        resumen = comprobar_tabla(leido, clima_salida, SALIDA_CLIMA, filas)
        return dict(resumen, semanas_con_dato=semanas_con_dato(leido, ["lluvia_mm", "temp_media", "humedad_media",
                                                                   "pct_agua"]))

    # Ambas salidas se escriben y comprueban antes de reemplazar cualquiera de las dos.
    control_casos, control_clima = publicar_varios(spark, [
        (casos, f"{processed}/casos", comprobar_casos,
         dict(base, entradas={"dengue": r_dengue, "leptospirosis": r_lepto})),
        (clima_salida, f"{processed}/clima", comprobar_clima,
         dict(base, entradas={"lluvia": r_lluvia, "clima": r_clima, "agua": r_agua})),
    ])
    return {"casos": control_casos, "clima": control_clima}


CODIGO = [Path(__file__).with_name(n) for n in ("calendario.py", "comun.py", "integrar.py")]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--raw", default="/raw")
    parser.add_argument("--processed", default="/processed")
    parser.add_argument("--desde", default=DESDE, help="primera semana, por ejemplo 2019-SE49")
    parser.add_argument("--hasta", default=HASTA, help="última semana, por ejemplo 2026-SE43")
    args = parser.parse_args(argv)
    desde, hasta = calendario.leer_etiqueta(args.desde), calendario.leer_etiqueta(args.hasta)
    spark = (SparkSession.builder.appName("hidrovigia-integrar")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        controles = ejecutar(spark, args.raw, args.processed, desde, hasta)
        for nombre, control in controles.items():
            print(json.dumps({"salida": control["destino"], "filas": control["filas"], "nulos": control["nulos"],
                              "semanas_con_dato": control["semanas_con_dato"]}, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
