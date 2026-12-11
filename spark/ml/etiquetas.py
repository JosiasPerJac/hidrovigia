"""Calcula el canal endémico y las etiquetas de brote a 2–4 semanas."""

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import calendario
import comun
from comun import CLAVES, ErrorDatos, comprobar_tabla, exigir_ninguna, leer_json, publicar, version_codigo


INICIO_REFERENCIA, FIN_REFERENCIA = 2020, 2024
MIN_ANIOS, RADIO_MAXIMO = 3, 2
HORIZONTES = (2, 3, 4)
ENFERMEDADES = {"dengue": "casos_dengue", "lepto": "casos_lepto"}
DETALLE = {"umbral": "double", "radio": "int", "anios": "int", "observaciones": "int"}
RESULTADOS = {"etiqueta": "int", **DETALLE}
CONTRATO = [(c, "string" if c == "provincia_cod" else "int") for c in CLAVES] + [
    (f"{campo}_{enfermedad}", tipo)
    for enfermedad in ENFERMEDADES for campo, tipo in RESULTADOS.items()
]


def distancias_estacionales(inicio, fin):
    """Distancia en semanas dentro de cada año histórico, con continuidad diciembre–enero."""
    for anio in range(inicio, fin + 1):
        semanas = calendario.semanas_del_anio(anio)
        for objetivo in range(1, 54):
            for observada in range(1, semanas + 1):
                if objetivo <= semanas:
                    diferencia = abs(objetivo - observada)
                    distancia = min(diferencia, semanas - diferencia)
                else:
                    # Si falta la SE53, su centro virtual queda entre la SE52 y la SE01.
                    distancia = min(semanas + 1 - observada, observada)
                if distancia <= RADIO_MAXIMO:
                    yield anio, observada, objetivo, distancia


def calcular_canal(spark, casos, inicio=INICIO_REFERENCIA, fin=FIN_REFERENCIA):
    """Elige el menor radio con tres años observados y excluye el año histórico a evaluar."""
    distancias = spark.createDataFrame(
        list(distancias_estacionales(inicio, fin)),
        "anio int, semana_epi int, objetivo int, distancia int",
    )
    anios_canal = spark.range(inicio, fin + 2).select(F.col("id").cast("int").alias("anio_canal"))
    observaciones = (
        casos.filter(F.col("casos").isNotNull()).join(F.broadcast(distancias), ["anio", "semana_epi"])
        .crossJoin(F.broadcast(anios_canal)).where(F.col("anio") != F.col("anio_canal"))
    )
    claves = ["provincia_cod", "enfermedad", "anio_canal", "objetivo"]
    candidatos = (
        observaciones.withColumn("radio", F.explode(F.sequence("distancia", F.lit(RADIO_MAXIMO))))
        .groupBy(*claves, "radio")
        .agg(
            F.countDistinct("anio").cast("int").alias("anios"),
            F.count("casos").cast("int").alias("observaciones"),
            (F.avg("casos") + 2 * F.stddev_samp("casos")).alias("umbral"),
        )
        .filter(F.col("anios") >= MIN_ANIOS)
    )
    orden = Window.partitionBy(*claves).orderBy("radio")
    return (
        candidatos.withColumn("orden", F.row_number().over(orden)).filter(F.col("orden") == 1)
        .drop("orden").withColumnRenamed("objetivo", "semana_epi")
    )


def casos_por_enfermedad(features):
    valores = [
        F.struct(F.lit(enfermedad).alias("enfermedad"), F.col(columna).alias("casos"))
        for enfermedad, columna in ENFERMEDADES.items()
    ]
    return features.select(*CLAVES, "indice", F.explode(F.array(*valores)).alias("dato")).select(
        *CLAVES, "indice", "dato.*",
    )


def calcular_etiquetas(semanales, fin_referencia=FIN_REFERENCIA):
    """Busca los tres horizontes por índice CDC y preserva las ventanas indeterminadas."""
    corte = calendario.indice(fin_referencia, calendario.semanas_del_anio(fin_referencia))
    futuro = semanales.select(
        "provincia_cod", "enfermedad", F.col("indice").alias("indice_futuro"), "brote",
    )
    origenes = semanales.select(*CLAVES, "indice", "enfermedad", *DETALLE)
    horizonte = F.explode(F.array(*[F.col("indice") + k for k in HORIZONTES]))
    evidencias = origenes.withColumn("indice_futuro", horizonte).join(
        futuro, ["provincia_cod", "enfermedad", "indice_futuro"], "left",
    )
    ventanas = evidencias.groupBy(*CLAVES, "indice", "enfermedad", *DETALLE).agg(
        F.max("brote").alias("hay_brote"), F.count("brote").alias("conocidas"),
    )
    cruza_corte = (F.col("indice") <= corte) & (F.col("indice") + max(HORIZONTES) > corte)
    etiquetas = ventanas.withColumn(
        "etiqueta",
        F.when(cruza_corte, F.lit(None).cast("int"))
        .when(F.col("hay_brote") == 1, 1)
        .when(F.col("conocidas") == len(HORIZONTES), 0),
    )
    return etiquetas.groupBy(*CLAVES).agg(*[
        F.max(F.when(F.col("enfermedad") == enfermedad, F.col(campo))).alias(f"{campo}_{enfermedad}")
        for enfermedad in ENFERMEDADES for campo in RESULTADOS
    ])


def resumen_etiquetas(df):
    filas = df.groupBy("anio").agg(*[
        F.count(F.when(condicion, True)).alias(f"{estado}_{enfermedad}")
        for enfermedad in ENFERMEDADES
        for estado, condicion in (
            ("positivas", F.col(f"etiqueta_{enfermedad}") == 1),
            ("negativas", F.col(f"etiqueta_{enfermedad}") == 0),
            ("indeterminadas", F.col(f"etiqueta_{enfermedad}").isNull()),
        )
    ]).orderBy("anio").collect()
    return {str(fila.anio): {c: fila[c] for c in fila.asDict() if c != "anio"} for fila in filas}


def indexar_semanas(spark, features, origen):
    extremos = features.agg(F.min("anio").alias("inicio"), F.max("anio").alias("fin")).first()
    if extremos.inicio is None:
        raise ErrorDatos(f"{origen} está vacío")

    calendario_semanal = spark.createDataFrame(
        [(s["anio"], s["semana_epi"], s["indice"]) for s in calendario.rango(
            (extremos.inicio, 1), (extremos.fin, calendario.semanas_del_anio(extremos.fin)),
        )],
        "anio int, semana_epi int, indice int",
    )
    indexadas = features.join(F.broadcast(calendario_semanal), ["anio", "semana_epi"], "left")
    exigir_ninguna(
        indexadas.filter(F.col("indice").isNull() | F.col("provincia_cod").isNull()),
        f"{origen} tiene una clave epidemiológica inválida",
    )
    exigir_ninguna(
        features.groupBy(*CLAVES).count().filter(F.col("count") > 1),
        f"{origen} tiene claves repetidas",
    )
    return indexadas


def evaluar_semanas(spark, indexadas, fin_referencia):
    casos = casos_por_enfermedad(indexadas)
    canal = calcular_canal(spark, casos, fin=fin_referencia)
    return (
        casos.withColumn("anio_canal", F.least(F.col("anio"), F.lit(fin_referencia + 1)))
        .join(canal, ["provincia_cod", "enfermedad", "anio_canal", "semana_epi"], "left")
        .withColumn("brote", (F.col("casos") > F.col("umbral")).cast("int"))
    )


def ejecutar(spark, processed):
    processed = processed.rstrip("/")
    origen = f"{processed}/features"
    _, huella = leer_json(spark, f"{origen}/_control.json")
    features = spark.read.parquet(origen).select(*CLAVES, *ENFERMEDADES.values()).cache()
    indexadas = indexar_semanas(spark, features, origen)
    semanales = evaluar_semanas(spark, indexadas, FIN_REFERENCIA).cache()
    etiquetas = calcular_etiquetas(semanales).cache()
    filas = features.count()

    def comprobar(leido):
        resumen = comprobar_tabla(leido, etiquetas, CONTRATO, filas)
        return dict(resumen, etiquetas_por_anio=resumen_etiquetas(leido))

    codigo = [Path(__file__), Path(calendario.__file__), Path(comun.__file__)]
    control = {
        "trabajo": "etiquetas", "version_codigo": version_codigo(*codigo),
        "entrada": {"ruta": origen, "control": huella},
        "referencia": [INICIO_REFERENCIA, FIN_REFERENCIA], "min_anios": MIN_ANIOS,
        "radio_maximo": RADIO_MAXIMO, "horizontes": list(HORIZONTES),
        "desviacion": "muestral", "multiplicador": 2, "excluir_anio_evaluado_de_la_referencia": True,
    }
    try:
        return publicar(spark, etiquetas, f"{processed}/etiquetas", comprobar, control)
    finally:
        etiquetas.unpersist()
        semanales.unpersist()
        features.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--processed", default="/processed")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("hidrovigia-etiquetas").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        control = ejecutar(spark, args.processed)
        print(json.dumps({k: control[k] for k in ("destino", "filas", "etiquetas_por_anio")}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
