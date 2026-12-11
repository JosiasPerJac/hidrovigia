"""Entrena Random Forest y GBT y compara sus predicciones fuera de la muestra."""

import argparse
import json
import uuid
from itertools import groupby
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.feature import SQLTransformer, VectorAssembler
from pyspark.sql import SparkSession, functions as F

import calendario
import comun
import etiquetas
from comun import CLAVES, ErrorDatos, ahora, borrar, escribir_texto, leer_json, recuperar, version_codigo
from variables import CONTRATO


ANIO_VALIDACION = etiquetas.FIN_REFERENCIA
SEMILLA = 42
PROFUNDIDADES = (3, 5)
UMBRALES = (0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8)
ALGORITMOS = {"rf": RandomForestClassifier, "gbt": GBTClassifier}
PARAMETROS = {"rf": {"numTrees": 32}, "gbt": {"maxIter": 20, "stepSize": 0.1}}
CASOS = [nombre for nombre, _ in CONTRATO if nombre.startswith("casos_")]
PREDICTORAS = ["semana_epi"] + CASOS + [nombre for nombre, tipo in CONTRATO if tipo == "double"]
VALOR_AUSENTE = -1.0


def clasificador(algoritmo, profundidad):
    imputacion = ", ".join(f"COALESCE(CAST({nombre} AS DOUBLE), {VALOR_AUSENTE}) AS ml_{nombre}" for nombre in CASOS)
    preparar = SQLTransformer(statement=f"SELECT *, {imputacion} FROM __THIS__")
    armar = VectorAssembler(inputCols=[f"ml_{c}" if c in CASOS else c for c in PREDICTORAS], outputCol="features")
    arboles = ALGORITMOS[algoritmo](
        maxDepth=profundidad, minInstancesPerNode=5, seed=SEMILLA, weightCol="peso", **PARAMETROS[algoritmo],
    )
    return Pipeline(stages=[preparar, armar, arboles])


def con_etiqueta(df, enfermedad):
    nombre = f"etiqueta_{enfermedad}"
    return df.filter(F.col(nombre).isNotNull()).select(
        *dict.fromkeys([*CLAVES, *PREDICTORAS]), F.col(nombre).cast("double").alias("label"),
    ).coalesce(4).cache()


def clases(df):
    cantidades = {int(fila.label): fila["count"] for fila in df.groupBy("label").count().collect()}
    return {"positivas": cantidades.get(1, 0), "negativas": cantidades.get(0, 0)}


def equilibrar(df, conteo):
    total = sum(conteo.values())
    return df.withColumn("peso", F.when(F.col("label") == 1, total / (2 * conteo["positivas"]))
                         .otherwise(total / (2 * conteo["negativas"])))


def puntuaciones(modelo, df):
    predicciones = modelo.transform(df).select("label", "probability")
    return [(int(f.label), float(f.probability[1])) for f in predicciones.collect()]


def auc_roc(datos):
    """Fracción de pares positivo-negativo ordenados correctamente, con medio punto por empate."""
    negativos_previos, positivos, pares = 0, 0, 0.0
    for _, grupo in groupby(sorted(datos, key=lambda fila: fila[1]), key=lambda fila: fila[1]):
        etiquetas_grupo = [etiqueta for etiqueta, _ in grupo]
        p = sum(etiquetas_grupo)
        n = len(etiquetas_grupo) - p
        pares += p * (negativos_previos + 0.5 * n)
        positivos += p
        negativos_previos += n
    return pares / (positivos * negativos_previos) if positivos and negativos_previos else None


def metricas(datos, umbral):
    vp = sum(y == 1 and p >= umbral for y, p in datos)
    fp = sum(y == 0 and p >= umbral for y, p in datos)
    fn = sum(y for y, _ in datos) - vp
    vn = len(datos) - vp - fp - fn
    return {
        "recall": vp / (vp + fn) if vp + fn else None,
        "precision": vp / (vp + fp) if vp + fp else 0.0,
        "f1": 2 * vp / (2 * vp + fp + fn) if 2 * vp + fp + fn else 0.0,
        "f2": 5 * vp / (5 * vp + fp + 4 * fn) if 5 * vp + fp + 4 * fn else 0.0,
        "vp": vp, "fp": fp, "vn": vn, "fn": fn,
    }


def orden(resultado):
    return tuple(resultado[c] for c in ("f2", "recall", "f1", "auc_roc"))


def validar(df, enfermedad):
    entrenamiento = con_etiqueta(df.where(F.col("anio") < ANIO_VALIDACION), enfermedad)
    validacion = con_etiqueta(df.where(F.col("anio") == ANIO_VALIDACION), enfermedad)
    cantidades = {"entrenamiento": clases(entrenamiento), "validacion": clases(validacion)}
    try:
        if not all(n for clases_periodo in cantidades.values() for n in clases_periodo.values()):
            return {
                "cobertura": cantidades, "criterio": "configuracion_fija_por_cobertura_insuficiente",
                "seleccionado": "rf",
                "algoritmos": {a: {"profundidad": PROFUNDIDADES[0], "umbral": 0.5} for a in ALGORITMOS},
            }
        ponderado = equilibrar(entrenamiento, cantidades["entrenamiento"])
        mejores = {}
        for algoritmo in ALGORITMOS:
            candidatos = []
            for profundidad in PROFUNDIDADES:
                modelo = clasificador(algoritmo, profundidad).fit(ponderado)
                datos = puntuaciones(modelo, validacion)
                auc = auc_roc(datos)
                candidatos.extend({"profundidad": profundidad, "umbral": umbral, "auc_roc": auc,
                                   **metricas(datos, umbral)} for umbral in UMBRALES)
            mejores[algoritmo] = max(candidatos, key=orden)
        return {"cobertura": cantidades, "criterio": "f2_en_validacion_temporal",
                "seleccionado": max(mejores, key=lambda a: orden(mejores[a])), "algoritmos": mejores}
    finally:
        entrenamiento.unpersist()
        validacion.unpersist()


def entrenar_final(df, enfermedad, configuracion):
    entrenamiento = con_etiqueta(df.where(F.col("anio") <= ANIO_VALIDACION), enfermedad)
    try:
        cobertura = clases(entrenamiento)
        if not all(cobertura.values()):
            raise ErrorDatos(f"Entrenamiento final sin ambas clases para {enfermedad}: {cobertura}")
        ponderado = equilibrar(entrenamiento, cobertura)
        modelos = {a: clasificador(a, cfg["profundidad"]).fit(ponderado)
                   for a, cfg in configuracion["algoritmos"].items()}
        return modelos, cobertura
    finally:
        entrenamiento.unpersist()


def evaluar_y_guardar(df, enfermedad, modelos, configuracion, temporal, destino):
    prueba = con_etiqueta(df.where(F.col("anio") > ANIO_VALIDACION), enfermedad)
    try:
        cobertura = clases(prueba)
        if not all(cobertura.values()):
            raise ErrorDatos(f"Prueba final sin ambas clases para {enfermedad}: {cobertura}")
        por_anio = {str(f.anio): f["count"] for f in prueba.groupBy("anio").count().orderBy("anio").collect()}
        comparacion = {}
        for algoritmo, modelo in modelos.items():
            ruta = f"{enfermedad}/{algoritmo}"
            modelo.write().save(f"{temporal}/{ruta}")
            recargado = PipelineModel.load(f"{temporal}/{ruta}")
            datos = puntuaciones(recargado, prueba)
            if len(datos) != sum(cobertura.values()):
                raise ErrorDatos(f"El modelo guardado perdió filas de prueba para {enfermedad}/{algoritmo}")
            umbral = configuracion["algoritmos"][algoritmo]["umbral"]
            comparacion[algoritmo] = {"ruta": f"{destino}/{ruta}", "umbral": umbral,
                                      "auc_roc": auc_roc(datos), **metricas(datos, umbral)}
        return {"cobertura": cobertura, "filas_por_anio": por_anio, "algoritmos": comparacion}
    finally:
        prueba.unpersist()


def ejecutar(spark, processed, destino):
    processed, destino = processed.rstrip("/"), destino.rstrip("/")
    origen, ruta_etiquetas = f"{processed}/features", f"{processed}/etiquetas"
    _, huella_features = leer_json(spark, f"{origen}/_control.json")
    control, huella_etiquetas = leer_json(spark, f"{ruta_etiquetas}/_control.json")
    if control["entrada"]["control"] != huella_features or control["referencia"] != [2020, ANIO_VALIDACION]:
        raise ErrorDatos("Las etiquetas no corresponden a estas variables y años: vuelve a ejecutar el etiquetado")
    columnas = [f"etiqueta_{enfermedad}" for enfermedad in etiquetas.ENFERMEDADES]
    variables = spark.read.parquet(origen).select(*dict.fromkeys([*CLAVES, *PREDICTORAS])).cache()
    objetivos = spark.read.parquet(ruta_etiquetas).select(*CLAVES, *columnas)
    final = variables.join(objetivos, CLAVES).cache()
    if final.count() != variables.count() or final.count() != control["filas"]:
        raise ErrorDatos("Las claves de variables y etiquetas no coinciden")

    hasta_validacion = variables.where(F.col("anio") <= ANIO_VALIDACION)
    indexadas = etiquetas.indexar_semanas(spark, hasta_validacion, origen)
    semanales = etiquetas.evaluar_semanas(spark, indexadas, ANIO_VALIDACION - 1).cache()
    objetivos_internos = etiquetas.calcular_etiquetas(semanales, ANIO_VALIDACION - 1).select(*CLAVES, *columnas)
    ultima_semana = calendario.semanas_del_anio(ANIO_VALIDACION) - max(etiquetas.HORIZONTES)
    interno = hasta_validacion.join(objetivos_internos, CLAVES).filter(
        (F.col("anio") < ANIO_VALIDACION) | (F.col("semana_epi") <= ultima_semana),
    ).cache()

    recuperar(spark, destino)
    temporal = f"{destino}.tmp-{uuid.uuid4().hex[:12]}"
    try:
        selecciones = {}
        for enfermedad in etiquetas.ENFERMEDADES:
            print(f"Validación temporal: {enfermedad}", flush=True)
            selecciones[enfermedad] = validar(interno, enfermedad)
            print(json.dumps({enfermedad: selecciones[enfermedad]}), flush=True)
        interno.unpersist()
        semanales.unpersist()

        entrenados = {}
        for enfermedad, config in selecciones.items():
            print(f"Entrenamiento final: {enfermedad}", flush=True)
            entrenados[enfermedad] = entrenar_final(final, enfermedad, config)

        resultados = {}
        for enfermedad, (modelos, cobertura) in entrenados.items():
            print(f"Prueba final y guardado: {enfermedad}", flush=True)
            seleccion = selecciones[enfermedad]
            prueba = evaluar_y_guardar(final, enfermedad, modelos, seleccion, temporal, destino)
            resultados[enfermedad] = {"validacion": seleccion, "entrenamiento_final": cobertura, "prueba": prueba}

        reporte = {
            "generado_utc": ahora(), "version_codigo": version_codigo(Path(__file__), Path(etiquetas.__file__)),
            "entrada": {"features": huella_features, "etiquetas": huella_etiquetas},
            "periodos": {"referencia_validacion": [2020, 2023], "validacion": 2024,
                         "entrenamiento_final": [2020, 2024], "prueba": [2025, 2026]},
            "predictoras": PREDICTORAS, "valor_ausente_casos": VALOR_AUSENTE, "semilla": SEMILLA,
            "parametros_fijos": PARAMETROS, "pesos": "n / (2 * n_clase)", "resultados": resultados,
        }
        escribir_texto(spark, f"{temporal}/metricas.json", json.dumps(reporte, ensure_ascii=False, indent=2) + "\n")
        comun._reemplazar(spark, temporal, destino)
        return reporte
    finally:
        borrar(spark, temporal)
        final.unpersist()
        variables.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--processed", default="/processed")
    parser.add_argument("--destino", default="/models/hidrovigia")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("hidrovigia-modelos").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        reporte = ejecutar(spark, args.processed, args.destino)
        print(json.dumps(reporte, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
