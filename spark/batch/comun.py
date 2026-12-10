"""Funciones comunes de los trabajos batch: archivos en HDFS, lectura validada, rejilla y publicación."""

import hashlib
import json
import math
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (DateType, DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType)

CLAVES = ["provincia_cod", "anio", "semana_epi"]
PARTICIONES = ["anio", "semana_epi"]
N_PROVINCIAS = 24
COLUMNAS_CATALOGO = [("provincia_cod", StringType()), ("provincia", StringType()), ("area_km2", DoubleType()),
                     ("poblacion", LongType()), ("densidad_pob", DoubleType())]
ESQUEMA_REJILLA = StructType([
    StructField("provincia_cod", StringType(), False), StructField("provincia", StringType(), False),
    StructField("anio", IntegerType(), False), StructField("semana_epi", IntegerType(), False),
    StructField("indice", IntegerType(), False), StructField("fecha_inicio", DateType(), False),
    StructField("fecha_fin", DateType(), False)])


class ErrorDatos(Exception):
    """Los datos no cumplen una regla del procesamiento; no se publica nada."""


def etiqueta(anio, semana):
    """Etiqueta de semana para mensajes; tolera valores nulos o no enteros de datos inválidos."""
    return f"{anio}-SE{semana:02d}" if isinstance(semana, int) else f"{anio}-SE{semana}"


def ahora():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def version_codigo(*archivos):
    """Huella corta del código que generó una salida (nombre y contenido de cada archivo)."""
    h = hashlib.sha256()
    for archivo in sorted(Path(a) for a in archivos):
        h.update(archivo.name.encode())
        h.update(archivo.read_bytes())
    return h.hexdigest()[:16]


def _ruta(spark, ruta):
    p = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(ruta)
    return p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), p


def existe(spark, ruta):
    fs, p = _ruta(spark, ruta)
    return fs.exists(p)


def borrar(spark, ruta):
    fs, p = _ruta(spark, ruta)
    if fs.exists(p):
        fs.delete(p, True)


def leer_bytes(spark, ruta):
    fs, p = _ruta(spark, ruta)
    if not fs.exists(p) or not fs.getFileStatus(p).isFile():
        raise ErrorDatos(f"No existe el archivo {ruta}")
    # Lectura directa desde el driver: binaryFiles omite los archivos que empiezan por «_» (_control.json).
    flujo = fs.open(p)
    try:
        return bytes(spark.sparkContext._jvm.org.apache.commons.io.IOUtils.toByteArray(flujo))
    finally:
        flujo.close()


def escribir_texto(spark, ruta, texto):
    fs, p = _ruta(spark, ruta)
    flujo = fs.create(p, False)
    try:
        flujo.write(bytearray(texto.encode("utf-8")))
    finally:
        flujo.close()


def huella(contenido):
    return {"bytes": len(contenido), "sha256": hashlib.sha256(contenido).hexdigest()}


def leer_json(spark, ruta):
    contenido = leer_bytes(spark, ruta)
    return json.loads(contenido.decode("utf-8")), huella(contenido)


def comprobar_huella(nombre, obtenida, esperada):
    """Exige que el archivo leído sea la generación registrada en el control de su ingesta."""
    if not esperada or not esperada.get("sha256"):
        raise ErrorDatos(f"El control de origen no registra {nombre}")
    for clave in ("bytes", "sha256"):
        if clave in esperada and esperada[clave] != obtenida[clave]:
            raise ErrorDatos(f"{nombre} no coincide con su control de origen ({clave})")


def leer_csv(spark, ruta, columnas):
    """Lee un CSV con esquema explícito, tras comprobar que la cabecera es exactamente la esperada."""
    contenido = leer_bytes(spark, ruta)
    cabecera = contenido.split(b"\n", 1)[0].decode("utf-8-sig").rstrip("\r").split(",")
    nombres = [n for n, _ in columnas]
    if cabecera != nombres:
        raise ErrorDatos(f"Cabecera inesperada en {ruta}: {cabecera}")
    esquema = StructType([StructField(n, t, True) for n, t in columnas])
    df = spark.read.csv(ruta, header=True, schema=esquema, mode="FAILFAST", encoding="UTF-8")
    try:
        # Se piden todas las columnas: con la poda de columnas de Spark, FAILFAST solo
        # convertiría las que use cada consulta y un valor inválido en otra pasaría inadvertido.
        df.select([F.count(F.col(n)) for n in nombres]).first()
    except Exception as error:
        raise ErrorDatos(f"{ruta}: hay valores que no se pueden convertir al esquema esperado") from error
    return df, huella(contenido)


def validar_catalogo(filas, n_provincias=N_PROVINCIAS):
    codigos = [f["provincia_cod"] for f in filas]
    if len(filas) != n_provincias or len(set(codigos)) != n_provincias:
        raise ErrorDatos(f"El catálogo debe tener {n_provincias} provincias con código único")
    for f in filas:
        if not re.fullmatch(r"\d\d", f["provincia_cod"] or "") or not f["provincia"]:
            raise ErrorDatos(f"Provincia sin código o nombre válido en el catálogo: {f}")
        densidad = f["densidad_pob"]
        if densidad is None or not math.isfinite(densidad) or densidad <= 0:
            raise ErrorDatos(f"Densidad no positiva o no finita en el catálogo: {f['provincia_cod']}")


def leer_catalogo(spark, raw, n_provincias=N_PROVINCIAS):
    """Catálogo de provincias de /raw/geo, verificado contra metadatos.json."""
    metadatos, h_meta = leer_json(spark, f"{raw}/geo/metadatos.json")
    df, h = leer_csv(spark, f"{raw}/geo/catalogo_provincias.csv", COLUMNAS_CATALOGO)
    registrados = {a.get("ruta"): a for a in metadatos.get("archivos", [])}
    comprobar_huella("geo/catalogo_provincias.csv", h, registrados.get("catalogo_provincias.csv"))
    filas = [f.asDict() for f in df.orderBy("provincia_cod").collect()]
    validar_catalogo(filas, n_provincias)
    return filas, df, {"geo/metadatos.json": h_meta, "geo/catalogo_provincias.csv": h}


def crear_rejilla(spark, provincias, semanas):
    """Provincia × semana CDC con índice absoluto de semana y fechas de inicio y fin."""
    filas = [(p["provincia_cod"], p["provincia"], s["anio"], s["semana_epi"], s["indice"],
              s["fecha_inicio"], s["fecha_fin"]) for p in provincias for s in semanas]
    return spark.createDataFrame(filas, ESQUEMA_REJILLA)


def esquema(df):
    return [(c.name, c.dataType.simpleString()) for c in df.schema.fields]


def exigir_ninguna(df, mensaje):
    """Falla si el DataFrame tiene filas, citando hasta tres claves de ejemplo."""
    ejemplos = df.select(*CLAVES).limit(3).collect()
    if ejemplos:
        claves = ", ".join(f"{f.provincia_cod} {etiqueta(f.anio, f.semana_epi)}" for f in ejemplos)
        raise ErrorDatos(f"{mensaje}: {claves}")


def contar_nulos(df, columnas):
    fila = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in columnas]).first()
    return {c: int(fila[c] or 0) for c in columnas}


def comprobar_tabla(leido, esperado, columnas, filas_esperadas):
    """Relee lo escrito: esquema, número de filas, claves únicas e igualdad exacta con lo calculado."""
    obtenido = dict(esquema(leido))
    if obtenido != dict(columnas):
        raise ErrorDatos(f"Esquema escrito distinto del esperado: {sorted(obtenido.items())}")
    nombres = [n for n, _ in columnas]
    leido, esperado = leido.select(*nombres), esperado.select(*nombres)
    filas = leido.count()
    if filas != filas_esperadas:
        raise ErrorDatos(f"Se escribieron {filas} filas y se esperaban {filas_esperadas}")
    if leido.select(*CLAVES).distinct().count() != filas:
        raise ErrorDatos("Hay claves provincia × semana repetidas en lo escrito")
    if leido.exceptAll(esperado).limit(1).count() or esperado.exceptAll(leido).limit(1).count():
        raise ErrorDatos("Lo escrito no coincide con lo calculado")
    return {"filas": filas, "esquema": [list(c) for c in columnas], "nulos": contar_nulos(leido, nombres)}


def _renombrar(fs, origen, destino):
    return fs.rename(origen, destino)


def recuperar(spark, destino):
    """Repara lo que deja una ejecución interrumpida entre los dos cambios de nombre de `_reemplazar`.

    Si falta el destino, restituye la generación apartada más reciente; las demás apartadas ya estaban
    reemplazadas y se eliminan.
    """
    fs, p_destino = _ruta(spark, destino)
    padre, prefijo = p_destino.getParent(), p_destino.getName() + ".anterior-"
    if not fs.exists(padre):
        return None
    apartadas = sorted((s for s in fs.listStatus(padre) if s.getPath().getName().startswith(prefijo)),
                       key=lambda s: s.getModificationTime())
    restituida = None
    if apartadas and not fs.exists(p_destino):
        ultima = apartadas.pop()
        if not _renombrar(fs, ultima.getPath(), p_destino):
            raise ErrorDatos(f"No se pudo restituir la generación apartada de {destino}")
        restituida = ultima.getPath().getName()
    for estado in apartadas:
        fs.delete(estado.getPath(), True)
    return restituida


def _reemplazar(spark, temporal, destino):
    """Aparta la generación anterior y publica la nueva; si el segundo cambio de nombre falla, la restituye."""
    fs, p_destino = _ruta(spark, destino)
    _, p_temporal = _ruta(spark, temporal)
    anterior = None
    if fs.exists(p_destino):
        anterior = _ruta(spark, f"{destino}.anterior-{uuid.uuid4().hex[:12]}")[1]
        if not _renombrar(fs, p_destino, anterior):
            raise ErrorDatos(f"No se pudo apartar la generación anterior de {destino}")
    try:
        if not _renombrar(fs, p_temporal, p_destino):
            raise ErrorDatos(f"No se pudo publicar {destino}")
    except BaseException:
        if anterior is not None and not fs.exists(p_destino):
            _renombrar(fs, anterior, p_destino)
        raise
    if anterior is not None:
        fs.delete(anterior, True)


def preparar(spark, df, destino, comprobar, control):
    """Escribe Parquet particionado en una ruta temporal, lo relee, lo comprueba y añade `_control.json`."""
    destino = destino.rstrip("/")
    recuperar(spark, destino)
    temporal = f"{destino}.tmp-{uuid.uuid4().hex[:12]}"
    try:
        (df.repartition(8, *PARTICIONES).write.mode("errorifexists")
         .partitionBy(*PARTICIONES).parquet(temporal))
        resumen = comprobar(spark.read.parquet(temporal))
        control = dict(control, generado_utc=ahora(), destino=destino, particiones=PARTICIONES, **resumen)
        escribir_texto(spark, f"{temporal}/_control.json",
                       json.dumps(control, ensure_ascii=False, indent=2) + "\n")
    except BaseException:
        borrar(spark, temporal)
        raise
    return {"temporal": temporal, "destino": destino, "control": control}


def publicar_varios(spark, salidas):
    """Publica varias salidas (df, destino, comprobar, control) solo si todas se escriben y comprueban.

    Cada salida reemplaza a su generación anterior con dos cambios de nombre: apartar la anterior y
    publicar la nueva. Si el segundo falla se restituye la anterior, y una ejecución interrumpida entre
    ambos se repara al empezar la siguiente.
    """
    preparadas = []
    try:
        for df, destino, comprobar, control in salidas:
            preparadas.append(preparar(spark, df, destino, comprobar, control))
        for salida in preparadas:
            _reemplazar(spark, salida["temporal"], salida["destino"])
    except BaseException:
        for salida in preparadas:
            borrar(spark, salida["temporal"])
        raise
    return [salida["control"] for salida in preparadas]


def publicar(spark, df, destino, comprobar, control):
    return publicar_varios(spark, [(df, destino, comprobar, control)])[0]
