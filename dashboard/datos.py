"""Lectura de los datos de HidroVigía en HDFS, sin consumir offsets de Kafka."""

import io
import json
import os
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import urlopen

import pandas as pd
import pyarrow.parquet as pq
from shapely.geometry import shape
from shapely.ops import polylabel

import calendario


WEBHDFS = os.getenv("HIDROVIGIA_WEBHDFS", "http://namenode:9870").rstrip("/")
RUTA_ALERTAS = os.getenv("HIDROVIGIA_ALERTAS", "/streaming/riesgo/alertas").rstrip("/")
RUTA_GEO = "/raw/geo/limites_provincias.geojson"
RUTA_METRICAS = os.getenv("HIDROVIGIA_METRICAS", "/models/hidrovigia/metricas.json")
ENFERMEDADES = {"dengue": "Dengue", "lepto": "Leptospirosis"}
NIVELES = {"alto": "Alto", "medio": "Medio", "bajo": "Bajo", "sin_alerta": "Sin alerta"}
COLUMNAS_ALERTAS = ["alerta_id", "reproduccion_id", "provincia_cod", "anio", "semana_epi", "fecha_inicio",
                   "enfermedad", "probabilidad", "nivel", "modelo"]


class ErrorHdfs(RuntimeError):
    """WebHDFS no pudo leer una fuente del panel."""


def obtener(ruta, operacion, ausente=False):
    url = f"{WEBHDFS}/webhdfs/v1{quote(ruta, safe='/=')}?op={operacion}&user.name=hadoop"
    try:
        with urlopen(url, timeout=8) as respuesta:
            return respuesta.read()
    except HTTPError as error:
        if error.code == 404 and ausente:
            return None
        raise ErrorHdfs(f"HDFS devolvió HTTP {error.code} para {ruta}") from error
    except (URLError, TimeoutError) as error:
        raise ErrorHdfs(f"HDFS no respondió al leer {ruta}") from error


def cargar_metricas():
    """Leer el informe de métricas sin mezclarlo con los cortes semanales de alertas."""
    contenido = obtener(RUTA_METRICAS, "OPEN", ausente=True)
    if contenido is None:
        raise ErrorHdfs("No hay métricas publicadas en HDFS. Ejecuta el entrenamiento de los modelos.")
    try:
        informe = json.loads(contenido)
        return {campo: informe[campo] for campo in ("generado_utc", "periodos", "resultados")}
    except (ValueError, KeyError, TypeError) as error:
        raise ErrorHdfs("No se pudo leer el informe de métricas de los modelos.") from error


def listar(ruta, ausente=True):
    datos = obtener(ruta, "LISTSTATUS", ausente)
    return json.loads(datos)["FileStatuses"]["FileStatus"] if datos is not None else []


def listar_parquet(ruta):
    return [(f"{ruta}/{f['pathSuffix']}", f["modificationTime"])
            for f in listar(ruta) if f["type"] == "FILE" and f["pathSuffix"].endswith(".parquet")]


def leer_parquet(ruta, columnas):
    datos = obtener(ruta, "OPEN")
    return pq.ParquetFile(io.BytesIO(datos)).read(columns=columnas, use_threads=False).to_pandas()


@lru_cache(maxsize=80)
def leer_lote_alertas(ruta, modificado):
    return leer_parquet(ruta, COLUMNAS_ALERTAS).assign(_modificado=modificado)


def cargar_alertas():
    return _cargar_alertas(int(monotonic() // 10))


@lru_cache(maxsize=1)
def _cargar_alertas(_intervalo):
    archivos = []
    for lote in listar(RUTA_ALERTAS):
        if lote["type"] == "DIRECTORY" and lote["pathSuffix"].startswith("lote="):
            archivos.extend(listar_parquet(f"{RUTA_ALERTAS}/{lote['pathSuffix']}"))
    if not archivos:
        return pd.DataFrame(columns=COLUMNAS_ALERTAS)
    alertas = pd.concat([leer_lote_alertas(*archivo) for archivo in archivos], ignore_index=True)
    return alertas.sort_values("_modificado").drop_duplicates("alerta_id", keep="last")


def nombre_provincia(nombre):
    tildes = {"BOLIVAR": "Bolívar", "CANAR": "Cañar", "GALAPAGOS": "Galápagos", "LOS RIOS": "Los Ríos",
              "MANABI": "Manabí", "SANTO DOMINGO DE LOS TSACHILAS": "Santo Domingo de los Tsáchilas",
              "SUCUMBIOS": "Sucumbíos"}
    if nombre in tildes:
        return tildes[nombre]
    conectores = {"De", "Del", "La", "Las", "Los", "Y"}
    return " ".join(p.lower() if i and p in conectores else p for i, p in enumerate(nombre.title().split()))


def cargar_geometria():
    return _cargar_geometria(int(monotonic() // 3600))


@lru_cache(maxsize=1)
def _cargar_geometria(_intervalo):
    coleccion = json.loads(obtener(RUTA_GEO, "OPEN"))
    provincias = {}
    for elemento in coleccion["features"]:
        propiedades = elemento["properties"]
        codigo = propiedades["provincia_cod"]
        geometria = shape(elemento["geometry"]).simplify(0.006, preserve_topology=True)
        poligonos = [geometria] if geometria.geom_type == "Polygon" else list(geometria.geoms)
        x, y = [], []
        for poligono in poligonos:
            for anillo in (poligono.exterior, *poligono.interiors):
                lon, lat = anillo.xy
                x.extend([*lon, None])
                y.extend([*lat, None])
        centro = polylabel(max(poligonos, key=lambda p: p.area), tolerance=0.01)
        provincias[codigo] = {
            "nombre": nombre_provincia(propiedades["provincia"]), "x": x, "y": y,
            "centro": [centro.x, centro.y],
        }
    return provincias


def cargar_semana(codigo, campo_casos, semana):
    sufijo = f"anio={semana['anio']}/semana_epi={semana['semana_epi']}"
    valores = {"fecha": semana["fecha_inicio"], "semana": calendario.etiqueta(semana["anio"], semana["semana_epi"])}
    for fuente, campo, nombre in (("casos", campo_casos, "casos"), ("clima", "lluvia_mm", "lluvia")):
        encontrados = []
        for ruta, _ in listar_parquet(f"/processed/{fuente}/{sufijo}"):
            filas = leer_parquet(ruta, ["provincia_cod", campo])
            encontrados.extend(filas.loc[filas["provincia_cod"] == codigo, campo].tolist())
        if len(encontrados) > 1:
            raise ErrorHdfs(f"Registros históricos duplicados en {fuente}, {sufijo}, provincia {codigo}")
        valores[nombre] = encontrados[0] if encontrados else None
    return valores


def cargar_serie(codigo, enfermedad, hasta, longitud):
    return _cargar_serie(codigo, enfermedad, hasta, longitud, int(monotonic() // 600))


@lru_cache(maxsize=36)
def _cargar_serie(codigo, enfermedad, hasta, longitud, _intervalo):
    semanas = calendario.rango(calendario.desplazar(hasta, 1 - longitud), hasta)
    with ThreadPoolExecutor(max_workers=12) as executor:
        filas = list(executor.map(lambda s: cargar_semana(codigo, f"casos_{enfermedad}", s), semanas))
    return pd.DataFrame(filas)


def corte_provincial(alertas, reproduccion, enfermedad, semana):
    filas = alertas.loc[(alertas["reproduccion_id"] == reproduccion) & (alertas["enfermedad"] == enfermedad)
                        & (alertas["anio"] == semana[0]) & (alertas["semana_epi"] == semana[1])].copy()
    return filas.sort_values(["probabilidad", "provincia_cod"], ascending=[False, True])
