"""Une casos y clima de Kafka, aplica los modelos de HDFS y emite alertas semanales."""

import argparse
import json
from uuid import uuid4

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import DoubleType, IntegerType

import calendario
import comun
from comun import ErrorDatos, borrar, escribir_texto, existe, leer_catalogo, leer_json
from modelos import PREDICTORAS
from variables import CON_REZAGO, OBLIGATORIAS, REZAGOS


TOPICOS = {
    "casos-reportados": ("casos_dengue", "casos_lepto"),
    "clima": ("lluvia_mm", "temp_media", "humedad_media", "pct_agua"),
}
TOPICO_ALERTAS = "alertas-riesgo"
CLAVES = ["reproduccion_id", "provincia_cod", "indice"]
SEMANA = ["anio", "semana_epi"]
ESQUEMA = ("provincia_cod string, anio int, semana_epi int, casos_dengue int, casos_lepto int, "
           "lluvia_mm double, temp_media double, humedad_media double, pct_agua double")
CONTENIDO_ALERTA = ["alerta_id", "reproduccion_id", "provincia_cod", "provincia", *SEMANA, "fecha_inicio",
                    "enfermedad", "probabilidad", "nivel", "umbral", "modelo", "modelo_version"]


@F.udf(IntegerType())
def indice_cdc(anio, semana):
    if anio is None or semana is None:
        return None
    try:
        return calendario.indice(anio, semana)
    except (ValueError, OverflowError):
        return None


@F.udf(DoubleType())
def probabilidad_positiva(vector):
    return float(vector[1])


def extraer(lote, reproduccion_id):
    cabeceras = F.filter("headers", lambda h: h["key"] == "reproduccion_id")
    # Elemento cero de la lista de cabeceras; un evento sin ID es inválido.
    lote = lote.withColumn("reproduccion_id", cabeceras.getItem(0)["value"].cast("string"))
    if reproduccion_id:
        lote = lote.where(F.col("reproduccion_id") == reproduccion_id)
    valor = F.col("value").cast("string")
    filas = lote.select("topic", "partition", "offset", "reproduccion_id", F.col("key").cast("string").alias("clave"),
                        F.json_object_keys(valor).alias("campos"),
                        F.from_json(valor, ESQUEMA, {"mode": "FAILFAST"}).alias("datos"))
    datos = filas.select("*", "datos.*").drop("datos").withColumn("indice", indice_cdc(*SEMANA))
    campos_validos = F.lit(False)
    for topico, columnas in TOPICOS.items():
        estan = F.size(F.array_except(F.array(*[F.lit(c) for c in (*SEMANA, "provincia_cod", *columnas)]), "campos")) == 0
        campos_validos = campos_validos | ((F.col("topic") == topico) & estan)
    validos = (F.col("reproduccion_id").isNotNull() & (F.length(F.trim("reproduccion_id")) > 0)
               & F.col("provincia_cod").rlike("^[0-9]{2}$") & (F.col("provincia_cod") == F.col("clave"))
               & F.col("indice").isNotNull() & F.col("campos").isNotNull() & campos_validos)
    invalido = datos.where(~F.coalesce(validos, F.lit(False))).select("topic", "partition", "offset").first()
    if invalido:
        raise ErrorDatos(f"Mensaje inválido en {invalido.topic}:{invalido.partition}:{invalido.offset}")
    # Las columnas del otro tópico no forman parte del registro canónico.
    return datos.select("topic", *CLAVES, *SEMANA, *[
        F.when(F.col("topic") == topico, F.col(c)).alias(c) for topico, columnas in TOPICOS.items() for c in columnas
    ])


def construir_variables(historial, afectados, catalogo):
    historial = historial.dropDuplicates()
    repetido = historial.groupBy("topic", *CLAVES).count().where(F.col("count") > 1).first()
    if repetido:
        raise ErrorDatos(f"Mensajes contradictorios para {repetido.topic}/{repetido.reproduccion_id}/"
                         f"{repetido.provincia_cod}/{repetido.indice}")

    casos = historial.where(F.col("topic") == "casos-reportados").select(*CLAVES, *SEMANA, *TOPICOS["casos-reportados"])
    clima = historial.where(F.col("topic") == "clima").select(*CLAVES, *TOPICOS["clima"])
    unidos = casos.join(clima, CLAVES)
    orden = Window.partitionBy("reproduccion_id", "provincia_cod").orderBy("indice")
    columnas, presentes = [], []
    for k in REZAGOS:
        semana_anterior = orden.rangeBetween(-k, -k)
        columnas.extend(F.first(c).over(semana_anterior).alias(f"{prefijo}{k}")
                        for c, prefijo in CON_REZAGO.items())
        presentes.append((F.count(F.lit(1)).over(semana_anterior) == 1).alias(f"presente{k}"))
    variables = (unidos.select("*", *columnas, *presentes).join(afectados, CLAVES, "left_semi")
                 .join(F.broadcast(catalogo.select("provincia_cod", "provincia", "densidad_pob")), "provincia_cod"))
    for k in REZAGOS:
        variables = variables.where(F.col(f"presente{k}"))
    for c in OBLIGATORIAS:
        variables = variables.where(F.col(c).isNotNull() & ~F.isnan(c) & (F.abs(F.col(c)) != float("inf")))
    return variables.withColumn("fecha_inicio", F.date_add(F.lit(calendario.EPOCA), F.col("indice") * 7))


def nivel_riesgo(probabilidad, umbral):
    return (F.when(probabilidad >= umbral, "alto")
            .when(probabilidad >= umbral / 2, "medio").otherwise("bajo"))


def inferir(variables, modelos, version):
    resultados = []
    for enfermedad, (modelo, algoritmo, umbral) in modelos.items():
        score = modelo.transform(variables).select("reproduccion_id", "provincia_cod", "provincia", *SEMANA,
                                                  "fecha_inicio", probabilidad_positiva("probability").alias("probabilidad"))
        alerta_id = F.sha2(F.to_json(F.struct("reproduccion_id", "provincia_cod", *SEMANA,
                                              F.lit(enfermedad).alias("enfermedad"))), 256)
        resultados.append(score.select(alerta_id.alias("alerta_id"), "*", F.lit(enfermedad).alias("enfermedad"),
                                       nivel_riesgo(F.col("probabilidad"), umbral).alias("nivel"),
                                       F.lit(umbral).alias("umbral"), F.lit(algoritmo).alias("modelo"),
                                       F.lit(version).alias("modelo_version")))
    return resultados[0].unionByName(resultados[1]).select(*CONTENIDO_ALERTA)


def mensaje_kafka(alertas):
    return alertas.select(F.col("alerta_id").alias("key"),
                          F.to_json(F.struct(*CONTENIDO_ALERTA), {"dateFormat": "yyyy-MM-dd"}).alias("value"))


def guardar_lote(spark, df, ruta, estado):
    """Publica el lote Parquet completo con un renombrado de HDFS."""
    fs, destino = comun._ruta(spark, ruta)
    if fs.exists(destino):
        return
    temporal = f"{estado}/_temporales/{uuid4().hex}"
    try:
        df.write.parquet(temporal)
        _, origen = comun._ruta(spark, temporal)
        if not fs.mkdirs(destino.getParent()) or not fs.rename(origen, destino):
            raise ErrorDatos(f"No se pudo guardar el lote {ruta}")
    finally:
        borrar(spark, temporal)


def procesar_lote(lote, numero, estado, servidor, reproduccion_id, catalogo, modelos, version):
    spark = lote.sparkSession
    marca = f"{estado}/enviados/{numero}"
    if existe(spark, marca):
        return
    entradas = f"{estado}/entradas"
    alertas = f"{estado}/alertas"
    ruta_entrada, ruta_alertas = f"{entradas}/lote={numero}", f"{alertas}/lote={numero}"
    if not existe(spark, ruta_alertas):
        guardar_lote(spark, extraer(lote, reproduccion_id), ruta_entrada, estado)
        nuevas = spark.read.parquet(ruta_entrada)
        if nuevas.isEmpty():
            escribir_texto(spark, marca, "0\n")
            return
        desconocida = nuevas.join(catalogo.select("provincia_cod"), "provincia_cod", "left_anti").first()
        if desconocida:
            raise ErrorDatos(f"Código provincial fuera del catálogo: {desconocida.provincia_cod}")
        cambiadas = nuevas.select("reproduccion_id", "provincia_cod", "indice").distinct()
        afectados = cambiadas.select("reproduccion_id", "provincia_cod", F.explode(
            F.sequence("indice", F.col("indice") + max(REZAGOS))).alias("indice")).distinct()
        historial = (spark.read.parquet(entradas)
                     .join(afectados.select("reproduccion_id", "provincia_cod").distinct(),
                           ["reproduccion_id", "provincia_cod"], "left_semi").drop("lote"))
        calculadas = inferir(construir_variables(historial, afectados, catalogo), modelos, version)
        if existe(spark, alertas):
            calculadas = calculadas.join(spark.read.parquet(alertas).select("alerta_id"), "alerta_id", "left_anti")
        guardar_lote(spark, calculadas, ruta_alertas, estado)

    publicadas = spark.read.parquet(ruta_alertas)
    cantidad = publicadas.count()
    if cantidad:
        (mensaje_kafka(publicadas).write.format("kafka").option("kafka.bootstrap.servers", servidor)
         .option("kafka.enable.idempotence", "true").option("topic", TOPICO_ALERTAS).save())
    escribir_texto(spark, marca, f"{cantidad}\n")
    print(f"Lote {numero}: {cantidad} alertas en HDFS y Kafka", flush=True)


def modelos_guardados(spark, directorio):
    reporte, huella = leer_json(spark, f"{directorio}/metricas.json")
    if reporte["predictoras"] != PREDICTORAS:
        raise ErrorDatos("Los modelos guardados tienen otro contrato de variables")
    modelos = {}
    for enfermedad in ("dengue", "lepto"):
        resultado = reporte["resultados"][enfermedad]
        elegido = resultado["validacion"]["seleccionado"]
        umbral = resultado["prueba"]["algoritmos"][elegido]["umbral"]
        if elegido not in ("rf", "gbt") or not 0 < umbral < 1:
            raise ErrorDatos(f"Configuración inválida para el modelo de {enfermedad}")
        modelos[enfermedad] = PipelineModel.load(f"{directorio}/{enfermedad}/{elegido}"), elegido, umbral
    return modelos, huella["sha256"]


def iniciar(spark, args, estado):
    _, catalogo, huellas = leer_catalogo(spark, "/raw")
    catalogo = catalogo.select("provincia_cod", "provincia", "densidad_pob").cache()
    modelos, version = modelos_guardados(spark, args.modelos.rstrip("/"))
    ruta_control = f"{estado}/_control.json"
    control = {"servidor": args.bootstrap_server, "reproduccion_id": args.reproduccion_id,
               "modelos": args.modelos, "modelo_version": version, "catalogo": huellas}
    if existe(spark, ruta_control):
        anterior, _ = leer_json(spark, ruta_control)
        if anterior != control:
            raise ErrorDatos("El checkpoint usa otra reproducción, modelos o catálogo; elige otro --estado")
    else:
        escribir_texto(spark, ruta_control, json.dumps(control, ensure_ascii=False) + "\n")

    origen = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.bootstrap_server)
              .option("subscribe", ",".join(TOPICOS)).option("includeHeaders", "true")
              .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", args.max_offsets).load())
    flujo = (origen.writeStream.option("checkpointLocation", f"{estado}/checkpoint")
             .foreachBatch(lambda df, n: procesar_lote(df, n, estado, args.bootstrap_server, args.reproduccion_id,
                                                        catalogo, modelos, version)))
    flujo = flujo.trigger(availableNow=True) if args.hasta_agotar else flujo.trigger(processingTime="15 seconds")
    consulta = flujo.start()
    consulta.awaitTermination()


def verificar(spark, args, estado):
    alertas = spark.read.parquet(f"{estado}/alertas").cache()
    esperadas = mensaje_kafka(alertas).cache()
    total = esperadas.count()
    if not total or esperadas.select("key").distinct().count() != total:
        raise ErrorDatos("El histórico HDFS no tiene alertas o sus identificadores no son únicos")
    mensajes = (spark.read.format("kafka").option("kafka.bootstrap.servers", args.bootstrap_server)
                .option("subscribe", TOPICO_ALERTAS).option("startingOffsets", "earliest").load()
                .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value"))
    recibidas = mensajes.join(esperadas.select("key"), "key", "left_semi").cache()
    if esperadas.exceptAll(recibidas).limit(1).count() or recibidas.distinct().exceptAll(esperadas).limit(1).count():
        raise ErrorDatos("Hay alertas guardadas sin publicar o mensajes de Kafka distintos de HDFS")
    recuento = recibidas.count()
    desglose = [f.asDict() for f in alertas.groupBy("enfermedad", "modelo", "nivel").count()
                .orderBy("enfermedad", "nivel").collect()]
    print(json.dumps({"alertas_hdfs": total, "mensajes_kafka": recuento, "duplicados_kafka": recuento - total,
                      "desglose": desglose}, ensure_ascii=False), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--estado", default="/streaming/riesgo", help="directorio HDFS dedicado al flujo")
    parser.add_argument("--modelos", default="/models/hidrovigia")
    parser.add_argument("--bootstrap-server", default="kafka:29092")
    parser.add_argument("--reproduccion-id", help="procesa solo ese ID de los productores")
    parser.add_argument("--max-offsets", type=int, default=6000)
    modo = parser.add_mutually_exclusive_group()
    modo.add_argument("--hasta-agotar", action="store_true", help="procesa el histórico disponible y termina")
    modo.add_argument("--verificar", action="store_true", help="contrasta HDFS con el tópico, en solo lectura")
    args = parser.parse_args()
    if args.max_offsets < 1:
        parser.error("--max-offsets debe ser positivo")
    spark = SparkSession.builder.appName("hidrovigia-alertas").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        (verificar if args.verificar else iniciar)(spark, args, args.estado.rstrip("/"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
