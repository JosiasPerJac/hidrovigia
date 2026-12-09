#!/usr/bin/env python3
"""Descarga fuentes verificadas y construye el catálogo provincial de Ecuador."""

import argparse
import csv
import hashlib
import json
import math
import re
import subprocess
import sys
import unicodedata
import urllib.request
import uuid
import zipfile
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

from openpyxl import load_workbook
from pyproj import Geod
from shapely import orient_polygons
from shapely.geometry import mapping, shape
from shapely.validation import explain_validity


RAIZ = Path(__file__).resolve().parents[2]
PROVINCIAS = dict(enumerate([
    "AZUAY", "BOLIVAR", "CANAR", "CARCHI", "COTOPAXI", "CHIMBORAZO",
    "EL ORO", "ESMERALDAS", "GUAYAS", "IMBABURA", "LOJA", "LOS RIOS",
    "MANABI", "MORONA SANTIAGO", "NAPO", "PASTAZA", "PICHINCHA",
    "TUNGURAHUA", "ZAMORA CHINCHIPE", "GALAPAGOS", "SUCUMBIOS",
    "ORELLANA", "SANTO DOMINGO DE LOS TSACHILAS", "SANTA ELENA",
], 1))
PROVINCIAS = {f"{cod:02}": nombre for cod, nombre in PROVINCIAS.items()}
CODIGOS = {nombre: cod for cod, nombre in PROVINCIAS.items()}
CAMPOS = ["provincia_cod", "provincia", "area_km2", "poblacion", "densidad_pob"]
GEOD = Geod(ellps="WGS84")
FUENTES = {
    "limites": {
        "archivo": "limites_hdx_2017.geojson.zip",
        "url": "https://data.humdata.org/dataset/ab3c7592-3b0c-41cd-999a-2919a6b243f2/resource/cebeb2be-8933-4339-9364-e1c0ecb98dc8/download/ecu_admin_boundaries.geojson.zip",
        "pagina": "https://data.humdata.org/dataset/cod-ab-ecu",
        "sha256": "7cfaefdc409ae2db6b5942c93b1b584e7bcbbfb30b4282eff8e5c00f60112202",
        "creacion_limites": "2017-05-30",
        "valido_desde": "2019-07-24",
        "version": "COD-AB v01; recurso consultado el 2026-12-09",
        "licencia": "CC BY-IGO; OCHA ROLAC / OCHA FIS / HDX",
    },
    "poblacion": {
        "archivo": "poblacion_inec_revision2012.xlsx",
        "url": "https://www.ecuadorencifras.gob.ec/documentos/web-inec/Poblacion_y_Demografia/Proyecciones_Poblacionales/PROYECCION_PROVINCIAS_SEXOS_Y_AREAS_2010_2020.xlsx",
        "pagina": "https://www.ecuadorencifras.gob.ec/proyecciones-poblacionales-2010-2020/",
        "sha256": "8e318c978031c8f35f1ffa6349b124926a10158d080253c7427631b885e5be4c",
        "revision": 2012,
        "anio_referencia": 2020,
        "licencia": "CC BY 4.0; INEC Ecuador",
    },
}


def ahora():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sha256(archivo):
    with Path(archivo).open("rb") as entrada:
        return hashlib.file_digest(entrada, "sha256").hexdigest()


def guardar_json(archivo, contenido, indent=2):
    """Sustituye un archivo completo; no deja salidas JSON a medio escribir."""
    temporal = archivo.with_name(f".{archivo.name}.{uuid.uuid4().hex}.tmp")
    try:
        temporal.write_text(json.dumps(contenido, ensure_ascii=False, allow_nan=False,
                                        indent=indent) + "\n", encoding="utf-8")
        temporal.replace(archivo)
    finally:
        temporal.unlink(missing_ok=True)


def descargar(fuente, directorio):
    """Reutiliza únicamente una copia con el SHA-256 de la edición fijada."""
    archivo = directorio / fuente["archivo"]
    recibo = archivo.with_suffix(archivo.suffix + ".descarga.json")
    if archivo.exists():
        if sha256(archivo) != fuente["sha256"]:
            raise ValueError(f"SHA-256 incorrecto en {archivo}; revisar la copia local")
        if recibo.exists():
            datos = json.loads(recibo.read_text(encoding="utf-8"))
            if datos.get("sha256") == fuente["sha256"] and datos.get("url") == fuente["url"]:
                return archivo, datos
    temporal = archivo.with_name(f".{archivo.name}.{uuid.uuid4().hex}.tmp")
    try:
        solicitud = urllib.request.Request(fuente["url"], headers={"User-Agent": "HidroVigia/1.0"})
        with urllib.request.urlopen(solicitud, timeout=90) as respuesta, temporal.open("wb") as salida:
            while bloque := respuesta.read(1024 * 1024):
                salida.write(bloque)
            url_final = respuesta.url
        if sha256(temporal) != fuente["sha256"]:
            raise ValueError(f"La fuente {fuente['archivo']} cambió de contenido; revisar su edición antes de usarla")
        temporal.replace(archivo)
        datos = {"url": fuente["url"], "url_final": url_final, "sha256": fuente["sha256"],
                 "bytes": archivo.stat().st_size, "descargado_utc": ahora()}
        guardar_json(recibo, datos)
        return archivo, datos
    finally:
        temporal.unlink(missing_ok=True)


def normalizar_nombre(nombre):
    texto = "".join(c for c in unicodedata.normalize("NFKD", nombre.upper())
                    if not unicodedata.combining(c))
    texto = " ".join(texto.split())
    return {"SANTO DOMINGO": "SANTO DOMINGO DE LOS TSACHILAS"}.get(texto, texto)


def entero_positivo(valor, etiqueta):
    if (isinstance(valor, bool) or not isinstance(valor, (int, float))
            or not math.isfinite(valor) or valor <= 0 or int(valor) != valor):
        raise ValueError(f"Población inválida en {etiqueta}: {valor!r}")
    return int(valor)


def extraer_poblacion(filas):
    """Lee solo el primer bloque: total de ambos sexos y áreas, año 2020."""
    poblacion = {}
    controles = {}
    en_total = False
    columna = None
    for fila in filas:
        etiqueta = normalizar_nombre(str(fila[1] or "")) if len(fila) > 1 else ""
        if etiqueta == "POBLACION TOTAL":
            en_total = True
            continue
        if not en_total:
            continue
        if etiqueta.startswith("POBLACION "):
            break
        if 2020 in fila:
            columna = fila.index(2020)
            continue
        if not etiqueta or etiqueta.startswith("REGION") or etiqueta == "PROVINCIAS":
            continue
        # Los títulos repetidos preceden al bloque urbano, masculino o femenino.
        if etiqueta.startswith(("PROYECCION ", "PERIODO ")):
            continue
        if columna is None or len(fila) <= columna:
            raise ValueError("No se encontró la columna de población 2020")
        valor = entero_positivo(fila[columna], etiqueta)
        if etiqueta in CODIGOS:
            cod = CODIGOS[etiqueta]
            if cod in poblacion:
                raise ValueError(f"Provincia duplicada en población: {etiqueta}")
            poblacion[cod] = valor
        elif etiqueta in ("TOTAL PAIS", "ZONAS NO DELIMITADAS"):
            clave = "total_nacional" if etiqueta == "TOTAL PAIS" else "poblacion_no_delimitada"
            if clave in controles:
                raise ValueError(f"Total duplicado: {etiqueta}")
            controles[clave] = valor
        else:
            raise ValueError(f"Nombre no reconocido en población: {etiqueta}")
    if set(poblacion) != set(PROVINCIAS):
        raise ValueError("La población no contiene exactamente las 24 provincias")
    if set(controles) != {"total_nacional", "poblacion_no_delimitada"}:
        raise ValueError("Faltan los controles de total nacional o zonas no delimitadas")
    controles["total_24_provincias"] = sum(poblacion.values())
    if controles["total_24_provincias"] + controles["poblacion_no_delimitada"] != controles["total_nacional"]:
        raise ValueError("La suma provincial más zonas no delimitadas no coincide con el total nacional")
    return poblacion, controles


def area_geodesica(geometria):
    """Área en km² sobre WGS84, restando huecos y sumando islas."""
    if (geometria.geom_type not in {"Polygon", "MultiPolygon"}
            or geometria.is_empty or not geometria.is_valid):
        raise ValueError(f"Geometría provincial inválida: {explain_validity(geometria)}")
    geometria = orient_polygons(geometria)
    area = GEOD.geometry_area_perimeter(geometria)[0] / 1_000_000
    if not math.isfinite(area) or area <= 0:
        raise ValueError("El área geodésica debe ser finita y positiva")
    return area


def crear_catalogo(coleccion, poblacion):
    if coleccion.get("type") != "FeatureCollection":
        raise ValueError("Se esperaba una colección GeoJSON")
    crs = coleccion.get("crs", {}).get("properties", {}).get("name", "")
    if crs not in {"", "urn:ogc:def:crs:OGC:1.3:CRS84", "urn:ogc:def:crs:EPSG::4326", "EPSG:4326"}:
        raise ValueError(f"CRS no admitido: {crs}")
    if set(poblacion) != set(PROVINCIAS):
        raise ValueError("Se requiere población para las 24 provincias")
    features = {}
    exclusion = None
    for feature in coleccion["features"]:
        propiedades = feature["properties"]
        # adm1_pcode (ECU.001) es un identificador HDX; el código INEC está en srcid.
        identificador = propiedades.get("adm1_srcid", "")
        if not isinstance(identificador, str) or not re.fullmatch(r"EC\d{2}", identificador):
            raise ValueError(f"Código provincial no reconocido: {identificador}")
        cod = identificador[2:]
        nombre = normalizar_nombre(propiedades["adm1_name"])
        geometria = shape(feature["geometry"])
        limites = geometria.bounds
        if (len(limites) != 4 or not all(math.isfinite(x) for x in limites)
                or limites[0] < -94 or limites[2] > -74 or limites[1] < -6 or limites[3] > 3):
            raise ValueError(f"Coordenadas fuera del ámbito de Ecuador: {identificador}")
        area = area_geodesica(geometria)
        if cod == "90":
            if exclusion is not None or nombre != "ZONA NO DELIMITADA":
                raise ValueError("Categoría no delimitada duplicada o desconocida")
            exclusion = {"codigo_fuente": identificador, "nombre": propiedades["adm1_name"], "area_km2": area}
            continue
        if cod not in PROVINCIAS or nombre != PROVINCIAS[cod]:
            raise ValueError(f"Código y nombre provincial no coinciden: {identificador}, {nombre}")
        if cod in features:
            raise ValueError(f"Código provincial duplicado: {cod}")
        habitantes = entero_positivo(poblacion[cod], nombre)
        registro = dict(zip(CAMPOS, [cod, nombre, area, habitantes, habitantes / area]))
        features[cod] = {"type": "Feature", "properties": registro,
                         "geometry": mapping(orient_polygons(geometria))}
    if set(features) != set(PROVINCIAS) or exclusion is None:
        raise ValueError("Los límites no contienen las 24 provincias y la categoría no delimitada")
    ordenadas = [features[cod] for cod in sorted(features)]
    return ([f["properties"] for f in ordenadas],
            {"type": "FeatureCollection", "features": ordenadas}, exclusion)


def subir_hdfs(directorio, archivos):
    """Carga únicamente los archivos de esta ingesta y verifica su lectura completa."""
    base = ["docker", "compose", "exec", "-T", "-e", "HADOOP_USER_NAME=hadoop",
            "namenode", "hdfs", "dfs"]
    subprocess.run(base + ["-mkdir", "-p", "/raw/geo/fuentes"], cwd=RAIZ, check=True)
    for archivo in archivos:
        destino = "/raw/geo/" + archivo.relative_to(directorio).as_posix()
        with archivo.open("rb") as entrada:
            subprocess.run(base + ["-put", "-f", "-", destino], cwd=RAIZ, stdin=entrada, check=True)
        lectura = subprocess.Popen(base + ["-cat", destino], cwd=RAIZ, stdout=subprocess.PIPE)
        resumen = hashlib.sha256()
        try:
            while bloque := lectura.stdout.read(1024 * 1024):
                resumen.update(bloque)
        finally:
            lectura.stdout.close()
            codigo = lectura.wait()
        if codigo != 0 or resumen.hexdigest() != sha256(archivo):
            raise ValueError(f"La lectura HDFS no coincide con el archivo local: {destino}")
        print(f"HDFS verificado: {destino}", flush=True)


def ejecutar(directorio, sin_hdfs=False):
    directorio = directorio.resolve()
    fuentes_dir = directorio / "fuentes"
    fuentes_dir.mkdir(parents=True, exist_ok=True)
    fuentes = {}
    archivos = []
    for clave, fuente in FUENTES.items():
        print(f"Comprobando fuente: {fuente['archivo']}", flush=True)
        archivo, recibo = descargar(fuente, fuentes_dir)
        archivos.append(archivo)
        fuentes[clave] = {**fuente, **recibo}
    libro = load_workbook(fuentes_dir / FUENTES["poblacion"]["archivo"], read_only=True, data_only=True)
    try:
        poblacion, controles = extraer_poblacion(libro["PROYECCION FINAL"].iter_rows(values_only=True))
    finally:
        libro.close()
    with zipfile.ZipFile(fuentes_dir / FUENTES["limites"]["archivo"]) as comprimido:
        # Leer solo esta capa, sin extraer rutas ni los otros niveles del ZIP.
        limites = json.loads(comprimido.read("ecu_admin1.geojson"))
    filas, geo, exclusion = crear_catalogo(limites, poblacion)
    csv_path = directorio / "catalogo_provincias.csv"
    temporal = csv_path.with_suffix(".csv.tmp")
    try:
        with temporal.open("w", encoding="utf-8", newline="") as salida:
            escritor = csv.DictWriter(salida, fieldnames=CAMPOS)
            escritor.writeheader()
            escritor.writerows(filas)
        temporal.replace(csv_path)
    finally:
        temporal.unlink(missing_ok=True)
    geo_path = directorio / "limites_provincias.geojson"
    guardar_json(geo_path, geo, indent=None)
    archivos += [csv_path, geo_path]
    metadatos_path = directorio / "metadatos.json"
    guardar_json(metadatos_path, {
        "generado_utc": ahora(), "fuentes": fuentes,
        "poblacion": {"anio_referencia": 2020, "revision_inec": 2012,
                      "uso": "referencia estática; no es una serie anual ni un censo", **controles},
        "cartografia": {"crs": "OGC:CRS84 (longitud, latitud)", "elipsoide": "WGS84",
                        "area_unidad": "km2", "densidad_unidad": "hab/km2",
                        "provincias": 24, "zona_no_delimitada_excluida": exclusion},
        "criterio_exclusion": "EC90 no es provincia; sus límites y población se conservan en las fuentes, sin reasignarlos",
        "columnas": {"provincia_cod": "string de dos dígitos; conservar ceros iniciales al leer CSV",
                     "provincia": "nombre INEC en mayúsculas sin tildes", "area_km2": "double",
                     "poblacion": "int", "densidad_pob": "double; poblacion / area_km2"},
        "dependencias": {p: version(p) for p in ("openpyxl", "pyproj", "shapely")},
        "archivos": [{"ruta": p.relative_to(directorio).as_posix(), "bytes": p.stat().st_size,
                      "sha256": sha256(p)} for p in archivos],
    })
    # El manifiesto se publica al final, después de comprobar los archivos referidos.
    if not sin_hdfs:
        subir_hdfs(directorio, archivos + [metadatos_path])
    print(f"Catálogo validado: {len(filas)} provincias; población {sum(poblacion.values()):,}; {csv_path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directorio", type=Path, default=RAIZ / "data/geo", help="Directorio local de datos")
    parser.add_argument("--sin-hdfs", action="store_true", help="Solo descarga y genera salidas locales")
    args = parser.parse_args()
    try:
        ejecutar(args.directorio, args.sin_hdfs)
    except (OSError, ValueError, KeyError, zipfile.BadZipFile, subprocess.CalledProcessError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
