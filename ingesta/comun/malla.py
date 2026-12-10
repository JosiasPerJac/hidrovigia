"""Pesos de área geodésica de celdas regulares en grados dentro de cada provincia."""

import hashlib
import json
import math
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import shapely
from pyproj import Geod
from shapely import orient_polygons
from shapely.geometry import shape
from shapely.validation import explain_validity

from ingesta.comun.archivos import escribir_bytes, leer_csv, sha256, texto_csv


GEOD = Geod(ellps="WGS84")
CODIGOS = [f"{i:02}" for i in range(1, 25)]
GALAPAGOS = "20"
TOLERANCIA_AREA = 1e-5


def zona(provincia_cod):
    return "galapagos" if provincia_cod == GALAPAGOS else "continente"


@dataclass(frozen=True)
class Malla:
    """Malla regular: borde oeste de la columna 0 y borde norte de la fila 0."""

    oeste: float
    norte: float
    paso: float
    columnas: int
    filas: int

    def bordes(self, fila, columna):
        oeste = round(self.oeste + columna * self.paso, 9)
        este = round(self.oeste + (columna + 1) * self.paso, 9)
        norte = round(self.norte - fila * self.paso, 9)
        sur = round(self.norte - (fila + 1) * self.paso, 9)
        return oeste, sur, este, norte

    def centro(self, fila, columna):
        oeste, sur, este, norte = self.bordes(fila, columna)
        return round((sur + norte) / 2, 6), round((oeste + este) / 2, 6)


def area_km2(geometria):
    """Área geodésica WGS84 en km², restando huecos y sumando islas."""
    if geometria.is_empty or geometria.geom_type not in {"Polygon", "MultiPolygon", "GeometryCollection"}:
        return 0.0
    if geometria.geom_type == "GeometryCollection":
        return sum(area_km2(parte) for parte in geometria.geoms)
    return abs(GEOD.geometry_area_perimeter(orient_polygons(geometria))[0]) / 1_000_000


def cargar_provincias(geojson, catalogo):
    """Lee los 24 polígonos de la cartografía y los contrasta con el catálogo."""
    filas = {f["provincia_cod"]: f for f in leer_csv(catalogo)}
    if sorted(filas) != CODIGOS:
        raise ValueError("El catálogo no contiene exactamente los 24 códigos provinciales")
    coleccion = json.loads(Path(geojson).read_text(encoding="utf-8"))
    provincias = {}
    for entidad in coleccion.get("features", []):
        propiedades = entidad.get("properties", {})
        cod = propiedades.get("provincia_cod")
        if cod not in filas or cod in provincias:
            raise ValueError(f"Código provincial desconocido o repetido en límites: {cod!r}")
        if propiedades.get("provincia") != filas[cod]["provincia"]:
            raise ValueError(f"El nombre de {cod} no coincide con el catálogo")
        geometria = shape(entidad["geometry"])
        if geometria.geom_type not in {"Polygon", "MultiPolygon"} or not geometria.is_valid:
            raise ValueError(f"Geometría inválida para {cod}: {explain_validity(geometria)}")
        provincias[cod] = {"provincia_cod": cod, "provincia": filas[cod]["provincia"],
                           "area_km2": float(filas[cod]["area_km2"]), "geometria": geometria}
    if sorted(provincias) != CODIGOS:
        raise ValueError("Los límites no contienen exactamente las 24 provincias")
    return [provincias[cod] for cod in CODIGOS]


def pesos_area(provincias, malla, tolerancia=TOLERANCIA_AREA):
    """Devuelve una fila por provincia y celda con el área geodésica de su intersección."""
    salida = []
    for provincia in provincias:
        geometria = provincia["geometria"]
        minx, miny, maxx, maxy = geometria.bounds
        col0 = max(0, math.floor((minx - malla.oeste) / malla.paso))
        col1 = min(malla.columnas - 1, math.floor((maxx - malla.oeste) / malla.paso))
        fila0 = max(0, math.floor((malla.norte - maxy) / malla.paso))
        fila1 = min(malla.filas - 1, math.floor((malla.norte - miny) / malla.paso))
        celdas = [(f, c) for f in range(fila0, fila1 + 1) for c in range(col0, col1 + 1)]
        cajas = shapely.box(*np.array([malla.bordes(f, c) for f, c in celdas]).T)
        shapely.prepare(geometria)
        toca = shapely.intersects(geometria, cajas)
        partes = shapely.intersection(cajas[toca], geometria)
        total = 0.0
        filas = []
        for (fila, columna), parte in zip(np.array(celdas)[toca], partes):
            area = area_km2(parte)
            if area <= 0:
                continue
            lat, lon = malla.centro(int(fila), int(columna))
            filas.append({"provincia_cod": provincia["provincia_cod"],
                          "provincia": provincia["provincia"],
                          "zona": zona(provincia["provincia_cod"]),
                          "fila": int(fila), "columna": int(columna),
                          "lat": lat, "lon": lon, "area_km2": area})
            total += area
        referencia = provincia.get("area_km2") or area_km2(geometria)
        if not filas or abs(total - referencia) > tolerancia * referencia:
            raise ValueError(
                f"Las celdas de {provincia['provincia_cod']} suman {total:.6f} km² "
                f"y la provincia mide {referencia:.6f} km²")
        salida.extend(filas)
    return salida


def filas_csv(pesos):
    return [{**fila, "lat": f"{fila['lat']:.6f}", "lon": f"{fila['lon']:.6f}",
             "area_km2": f"{fila['area_km2']:.9f}"} for fila in pesos]


CAMPOS_PESOS = ["provincia_cod", "provincia", "zona", "fila", "columna", "lat", "lon", "area_km2"]


def fijar_pesos(ruta, pesos, esperado=None):
    """Escribe la tabla de pesos; con una descarga registrada, exige su huella antes de escribir."""
    ruta = Path(ruta)
    contenido = texto_csv(CAMPOS_PESOS, filas_csv(pesos))
    nueva = hashlib.sha256(contenido).hexdigest()
    if esperado is not None and nueva != esperado:
        raise ValueError(f"Los pesos recalculados no coinciden con los de la descarga registrada; "
                         f"{ruta.name} se conserva sin cambios")
    if not ruta.is_file() or sha256(ruta) != nueva:
        escribir_bytes(ruta, contenido)
    return leer_pesos(ruta), nueva


def leer_pesos(ruta):
    filas = []
    for fila in leer_csv(ruta):
        filas.append({**fila, "fila": int(fila["fila"]), "columna": int(fila["columna"]),
                      "lat": float(fila["lat"]), "lon": float(fila["lon"]),
                      "area_km2": float(fila["area_km2"])})
    if sorted({f["provincia_cod"] for f in filas}) != CODIGOS:
        raise ValueError("La tabla de pesos no cubre exactamente las 24 provincias")
    return filas


def media_ponderada(pesos, valores):
    """Media ponderada por área de las celdas con dato; devuelve (media, fracción de área)."""
    numerador = 0.0
    con_dato = 0.0
    total = 0.0
    for peso, valor in zip(pesos, valores):
        total += peso
        if valor is None or not math.isfinite(valor):
            continue
        numerador += peso * valor
        con_dato += peso
    if total <= 0:
        raise ValueError("La suma de pesos debe ser positiva")
    if con_dato == 0:
        return None, 0.0
    return numerador / con_dato, con_dato / total
