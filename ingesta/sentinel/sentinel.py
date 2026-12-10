"""Porcentaje del área provincial con agua anómala según Sentinel-1 VH, por semana epidemiológica.

Adapta a una serie semanal la práctica recomendada de UN-SPIDER para mapear inundaciones con
Sentinel-1 en Earth Engine: cada imagen de la semana se compara con una imagen de referencia de
la misma órbita (mediana de un año anterior) y se descartan el agua permanente, las pendientes
pronunciadas y los grupos de píxeles aislados. El cómputo corre en Earth Engine como tareas por
lotes; los resultados son tablas pequeñas que se descargan y se procesan en local.

Subcomandos:
  preparar   fija el corte, planifica las referencias y sube las provincias simplificadas
  exportar   lanza en Earth Engine las referencias y una tabla por año (reanudable; --relanzar
             repite las tareas que fallaron o se cancelaron antes)
  descargar  copia las tablas anuales terminadas a data/sentinel/resultados
  procesar   genera la tabla semanal con la imputación marcada y el control
  cargar     carga en /raw/sentinel y relee cada archivo desde HDFS
"""

import argparse
import hashlib
import json
import math
import os
import sys
import time
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from importlib.metadata import version
from pathlib import Path
from zoneinfo import ZoneInfo

from epiweeks import Week
from filelock import FileLock, Timeout as BloqueoOcupado
from shapely.geometry import mapping

from ingesta.comun import hdfs
from ingesta.comun.archivos import (ahora, decimal, escribir_bytes, escribir_csv, guardar_json, huella,
                                    leer_csv, leer_json, sha256)
from ingesta.comun.malla import CODIGOS, GALAPAGOS, cargar_provincias
from ingesta.comun.semanas import semanas_del_periodo, ultima_semana_completa


RAIZ = Path(__file__).resolve().parents[2]
GEO = RAIZ / "data/geo"
INICIO = date(2019, 12, 1)  # domingo de 2019-SE49: permite rezagos de 1 a 4 semanas en 2020-SE1
PRIMER_ANIO = 2015  # primer año completo de Sentinel-1 en Earth Engine
ZONA_HORARIA = "America/Guayaquil"
TZ = ZoneInfo(ZONA_HORARIA)
CARPETA = "hidrovigia"
COLECCION = "COPERNICUS/S1_GRD"
AGUA_JRC = "JRC/GSW1_4/GlobalSurfaceWater"
DEM = "WWF/HydroSHEDS/03VFDEM"
PASO = 0.0009  # grados, unos 100 m en Ecuador
TRANSFORMACION = [PASO, 0, -92.1, 0, -PASO, 1.5]
RETRASO_DIAS = 4  # margen para que Earth Engine termine de ingerir las imágenes recientes
ESPERA = 60
TOLERANCIA_AREA = 0.02
TERMINALES = {"SUCCEEDED", "FAILED", "CANCELLED"}
PARAMETROS = {
    "coleccion": COLECCION,
    "modo": "IW",
    "polarizacion": "VH (dB)",
    "malla": {"crs": "EPSG:4326", "transformacion": TRANSFORMACION},
    "referencia": "mediana de la misma órbita relativa y pasada en el año calendario anterior "
                  "más reciente con un mínimo de imágenes",
    "min_imagenes_referencia": 10,
    "umbral_cociente": 1.25,
    "condicion": "VH_semana / VH_referencia > umbral y VH_semana < VH_referencia, ambos en dB",
    "agua_permanente": f"{AGUA_JRC}: estacionalidad >= 10 meses",
    "estacionalidad_permanente": 10,
    "dem": DEM,
    "pendiente_max_grados": 5,
    "min_pixeles_conectados": 8,
    "simplificacion_grados": 0.0005,
    "cobertura_minima": 0.5,
    "zona_horaria": ZONA_HORARIA,
    "semana": "CDC, domingo a sábado; se combinan todas las imágenes de la semana",
}
METODO = hashlib.sha256(json.dumps(PARAMETROS, sort_keys=True).encode("utf-8")).hexdigest()[:16]
CAMPOS = ["provincia_cod", "provincia", "anio", "semana_epi", "fecha_inicio", "fecha_fin", "n_imagenes",
          "n_imagenes_sin_referencia", "area_km2", "area_observada_km2", "area_agua_km2", "cobertura_pct",
          "pct_agua_observado", "pct_agua", "agua_imputada", "semana_origen", "semanas_desde_observacion",
          "estado"]


# --- Calendario, plan y decisiones (sin Earth Engine) ---------------------------------------

def ms_local(dia):
    """Medianoche local de Ecuador continental en milisegundos UTC."""
    return int(datetime(dia.year, dia.month, dia.day, tzinfo=TZ).timestamp() * 1000)


def fecha_local(ms):
    return datetime.fromtimestamp(ms / 1000, TZ).date()


def etiqueta(anio, semana):
    return f"{anio}-SE{semana:02}"


def semanas(inicio, fin):
    """Semanas CDC completas entre `inicio` y `fin`, agrupadas por año epidemiológico."""
    grupos = defaultdict(list)
    for epi in semanas_del_periodo(inicio, fin):
        primero, ultimo = epi.startdate(), epi.enddate()
        if primero < inicio or ultimo > fin:
            continue
        grupos[epi.year].append({"anio": epi.year, "semana_epi": epi.week, "inicio": primero.isoformat(),
                                 "fin": ultimo.isoformat(), "inicio_ms": ms_local(primero),
                                 "fin_ms": ms_local(ultimo + timedelta(days=1))})
    return dict(grupos)


def anios_calendario(lista):
    """Años calendario de los días que cubren unas semanas."""
    return set(range(date.fromisoformat(lista[0]["inicio"]).year, date.fromisoformat(lista[-1]["fin"]).year + 1))


def fijar_fin(ultima_adquisicion, hoy, retraso=RETRASO_DIAS):
    """Sábado de la última semana completa con imágenes ya ingeridas."""
    anio, semana = ultima_semana_completa(min(ultima_adquisicion, hoy - timedelta(days=retraso)))
    return Week(anio, semana, system="cdc").enddate()


def clave(orbita, pasada, anio):
    return f"{orbita}_{pasada}_{anio}"


def plan_referencias(conteos, anios, minimo=PARAMETROS["min_imagenes_referencia"]):
    """Asigna a cada órbita, pasada y año con imágenes el año de su referencia.

    `conteos` es {(orbita, pasada, anio): imágenes}. La referencia es el año anterior más reciente
    con al menos `minimo` imágenes de esa órbita y pasada; nunca un año igual o posterior. Devuelve
    ({clave: año de referencia o None}, {(orbita, pasada, año de referencia): imágenes}).
    """
    claves, referencias = {}, {}
    for orbita, pasada, anio in sorted(k for k, n in conteos.items() if n and k[2] in anios):
        base = next((x for x in range(anio - 1, PRIMER_ANIO - 1, -1)
                     if conteos.get((orbita, pasada, x), 0) >= minimo), None)
        claves[clave(orbita, pasada, anio)] = base
        if base is not None:
            referencias[(orbita, pasada, base)] = conteos[(orbita, pasada, base)]
    return claves, referencias


def referencias_de(claves, anios):
    """Referencias que necesitan las imágenes de esos años calendario."""
    usadas = set()
    for texto, base in claves.items():
        orbita, pasada, anio = texto.split("_")
        if base is not None and int(anio) in anios:
            usadas.add((int(orbita), pasada, base))
    return sorted(usadas)


def nombre_referencia(orbita, pasada, anio):
    return f"referencias/vh_o{orbita:03}_{pasada}_{anio}"


def accion(existe, tarea):
    """Qué hacer con un producto de Earth Engine: 'listo', 'esperar' o 'lanzar'."""
    if existe:
        return "listo"
    if tarea and tarea.get("estado") not in TERMINALES:
        return "esperar"
    return "lanzar"


def imputar(filas, cobertura_minima=PARAMETROS["cobertura_minima"]):
    """Completa una serie provincial ordenada y consecutiva.

    Una semana es observada si se vio al menos `cobertura_minima` del área provincial; si no,
    repite el último valor observado y queda marcada. Antes de la primera observación no hay valor.
    """
    ultimo = None
    for i, fila in enumerate(filas):
        cobertura = fila["area_observada_km2"] / fila["area_km2"]
        observado = (100 * fila["area_agua_km2"] / fila["area_observada_km2"]
                     if fila["area_observada_km2"] > 0 else None)
        fila.update(cobertura_pct=100 * cobertura, pct_agua_observado=observado)
        if cobertura >= cobertura_minima:
            ultimo = (observado, etiqueta(fila["anio"], fila["semana_epi"]), i)
            fila.update(pct_agua=observado, agua_imputada=False, semana_origen=ultimo[1],
                        semanas_desde_observacion=0, estado="observada")
        elif ultimo is not None:
            fila.update(pct_agua=ultimo[0], agua_imputada=True, semana_origen=ultimo[1],
                        semanas_desde_observacion=i - ultimo[2], estado="imputada")
        else:
            fila.update(pct_agua=None, agua_imputada=None, semana_origen=None,
                        semanas_desde_observacion=None, estado="sin_observacion")
    return filas


def normalizar(fila):
    """Earth Engine puede devolver enteros como 2023.0 al leer una tabla exportada."""
    salida = dict(fila)
    for campo in ("anio", "semana_epi", "n_imagenes", "n_sin_referencia"):
        valor = salida.get(campo)
        if isinstance(valor, float) and valor.is_integer():
            salida[campo] = int(valor)
    return salida


def validar_filas(filas, anio, lista):
    """Comprueba que una tabla anual tenga cada provincia y semana una vez, del método vigente."""
    esperadas = {(cod, s["semana_epi"]): s for cod in CODIGOS for s in lista}
    vistas = set()
    for fila in filas:
        llave = (fila.get("provincia_cod"), fila.get("semana_epi"))
        semana = esperadas.get(llave)
        if semana is None or llave in vistas or fila.get("anio") != anio:
            raise ValueError(f"Fila inesperada o repetida en {anio}: {llave}")
        if fila.get("metodo") != METODO:
            raise ValueError(f"La tabla de {anio} se calculó con otro método")
        if (fila.get("inicio"), fila.get("fin")) != (semana["inicio"], semana["fin"]):
            raise ValueError(f"Fechas distintas a las previstas en {anio}: {llave}")
        numeros = [fila.get(c) for c in ("agua_m2", "observada_m2", "total_m2")]
        if not all(isinstance(v, (int, float)) and math.isfinite(v) and v >= 0 for v in numeros):
            raise ValueError(f"Áreas inválidas en {anio}: {llave}")
        agua, observada, total = numeros
        if total <= 0 or observada > total * (1 + 1e-6) or agua > observada * (1 + 1e-6) + 1:
            raise ValueError(f"Áreas incoherentes en {anio}: {llave}")
        for campo in ("n_imagenes", "n_sin_referencia"):
            if not isinstance(fila.get(campo), int) or fila[campo] < 0:
                raise ValueError(f"{campo} inválido en {anio}: {llave}")
        if observada > 0 and fila["n_imagenes"] == 0:
            raise ValueError(f"Área observada sin imágenes en {anio}: {llave}")
        vistas.add(llave)
    if vistas != set(esperadas):
        raise ValueError(f"La tabla de {anio} no tiene todas las provincias y semanas")
    return filas


def resumen_costos(estado):
    """EECU medidos por tipo de tarea y proyección del total con el costo por imagen observado."""
    tareas, plan = estado["tareas"], estado["plan"]
    referencias = plan["referencias"]
    imagenes = {int(a): n for a, n in plan["imagenes_por_anio"].items()}

    def medido(nombres_y_pesos):
        hechas = [(tareas[n]["eecu_s"], peso) for n, peso in nombres_y_pesos
                  if tareas.get(n, {}).get("estado") == "SUCCEEDED" and tareas[n].get("eecu_s")]
        return sum(e for e, _ in hechas), sum(p for _, p in hechas)

    ref_eecu, ref_img = medido([(r["nombre"], r["imagenes"]) for r in referencias])
    tab_eecu, tab_img = medido([(f"agua_{a}", n) for a, n in imagenes.items()])
    total_ref = sum(r["imagenes"] for r in referencias)
    total_tab = sum(imagenes.values())
    proyeccion = None
    if ref_img and tab_img:
        proyeccion = (ref_eecu / ref_img * total_ref + tab_eecu / tab_img * total_tab) / 3600
    # Lo consumido incluye tareas fallidas y relanzadas, que también gastan cuota.
    consumido = sum(t.get("eecu_s") or 0 for t in [*tareas.values(), *estado.get("historial", [])])
    return {"medido_eecu_h": consumido / 3600,
            "referencias_eecu_s_por_imagen": ref_eecu / ref_img if ref_img else None,
            "tablas_eecu_s_por_imagen": tab_eecu / tab_img if tab_img else None,
            "proyeccion_total_eecu_h": proyeccion}


# --- Earth Engine ---------------------------------------------------------------------------

def proyecto_ee():
    valor = os.environ.get("EE_PROJECT")
    ruta = RAIZ / ".env"
    if not valor and ruta.is_file():
        for linea in ruta.read_text(encoding="utf-8").splitlines():
            nombre, _, resto = linea.partition("=")
            if nombre.strip() == "EE_PROJECT":
                valor = resto.strip().strip("\"'")
    if not valor:
        raise ValueError("Falta EE_PROJECT en el entorno o en .env")
    return valor


class EarthEngine:
    """Acceso al proyecto de Earth Engine y a la carpeta de assets del proyecto."""

    def __init__(self):
        import ee

        self.ee = ee
        self.proyecto = proyecto_ee()
        ee.Initialize(project=self.proyecto)
        self.carpeta = f"projects/{self.proyecto}/assets/{CARPETA}"
        self._metodos = {}

    def ruta(self, nombre):
        return f"{self.carpeta}/{nombre}" if nombre else self.carpeta

    def asset(self, nombre):
        try:
            return self.ee.data.getAsset(self.ruta(nombre))
        except self.ee.EEException as error:
            texto = str(error).lower()
            if "not found" in texto or "does not exist" in texto:
                return None
            raise

    def crear(self, nombre, tipo):
        if self.asset(nombre) is None:
            self.ee.data.createAsset({"type": tipo}, self.ruta(nombre))

    def operacion(self, ident):
        return self.ee.data.getOperation(f"projects/{self.proyecto}/operations/{ident}")

    def propiedades_tabla(self, nombre, campos):
        """Propiedades del primer elemento de una tabla; se consultan una vez por ejecución."""
        if nombre not in self._metodos:
            primero = self.ee.FeatureCollection(self.ruta(nombre)).first()
            self._metodos[nombre] = self.ee.Dictionary(primero.toDictionary(campos)).getInfo()
        return self._metodos[nombre]


def coleccion_s1(ee):
    return (ee.ImageCollection(COLECCION)
            .filter(ee.Filter.eq("instrumentMode", "IW"))
            .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VH"))
            .select("VH"))


def mascara_apta(ee, p=PARAMETROS):
    """Píxeles donde se admite agua nueva: pendiente baja y fuera del agua permanente.

    Los rellenos amplían la huella (`sameFootprint=False`): la huella declarada del DEM de
    HydroSHEDS es un anillo de -145° a 180° que deja fuera a Ecuador, y con la huella original
    la máscara queda vacía y anula toda detección.
    """
    pendiente = ee.Terrain.slope(ee.Image(DEM)).unmask(0, False)
    permanente = ee.Image(AGUA_JRC).select("seasonality").gte(p["estacionalidad_permanente"]).unmask(0, False)
    return pendiente.lt(p["pendiente_max_grados"]).And(permanente.Not())


def region_ee(ee, zonas):
    poligonos = [[[[o, s], [e, s], [e, n], [o, n], [o, s]]] for o, s, e, n in zonas.values()]
    return ee.Geometry.MultiPolygon(poligonos, None, False)


def tabla_provincias(ctx, simplificadas, huella_fuente):
    ee = ctx.ee
    entidades = [ee.Feature(ee.Geometry(mapping(p["geometria"]), None, False),
                            {"provincia_cod": p["provincia_cod"], "provincia": p["provincia"],
                             "fuente_sha256": huella_fuente, "metodo": METODO})
                 for p in simplificadas]
    return ee.batch.Export.table.toAsset(collection=ee.FeatureCollection(entidades),
                                         description="hidrovigia_provincias", assetId=ctx.ruta("provincias"))


def tarea_referencia(ctx, orbita, pasada, anio, zonas):
    ee = ctx.ee
    region = region_ee(ee, zonas)
    coleccion = (coleccion_s1(ee).filterBounds(region)
                 .filterDate(ee.Date(ms_local(date(anio, 1, 1))), ee.Date(ms_local(date(anio + 1, 1, 1))))
                 .filter(ee.Filter.eq("relativeOrbitNumber_start", orbita))
                 .filter(ee.Filter.eq("orbitProperties_pass", "ASCENDING" if pasada == "A" else "DESCENDING")))
    imagen = (coleccion.median().multiply(100).round().toInt16().rename("vh")
              .set({"orbita": orbita, "pasada": pasada, "anio_referencia": anio,
                    "imagenes": coleccion.size(), "metodo": METODO}))
    area = coleccion.geometry().intersection(region, ee.ErrorMargin(1000)).bounds(ee.ErrorMargin(1000))
    nombre = nombre_referencia(orbita, pasada, anio)
    return ee.batch.Export.image.toAsset(
        image=imagen, description=f"hidrovigia_{nombre.replace('/', '_')}", assetId=ctx.ruta(nombre),
        region=area, crs="EPSG:4326", crsTransform=TRANSFORMACION, maxPixels=int(1e10),
        pyramidingPolicy={"vh": "mean"})


def tarea_tabla(ctx, anio, lista, claves, zonas):
    """Tabla anual: por provincia y semana, área con agua, área observada y área total en m²."""
    ee = ctx.ee
    p = PARAMETROS
    s1 = coleccion_s1(ee)
    region = region_ee(ee, zonas)
    provincias = ee.FeatureCollection(ctx.ruta("provincias"))
    referencias = ee.ImageCollection(ctx.ruta("referencias"))
    apta = mascara_apta(ee, p)
    plan = ee.Dictionary({k: v for k, v in claves.items() if v is not None})
    validas = ee.List(sorted(k for k, v in claves.items() if v is not None))
    vacio = ee.Image.constant([0, 0]).rename(["agua", "obs"]).toByte().updateMask(0)
    area = ee.Image.pixelArea()
    minimo = p["min_pixeles_conectados"]

    def con_clave(img):
        texto = (ee.Number(img.get("relativeOrbitNumber_start")).format("%d")
                 .cat("_").cat(ee.String(img.get("orbitProperties_pass")).slice(0, 1))
                 .cat("_").cat(ee.Date(img.get("system:time_start")).format("YYYY", ZONA_HORARIA)))
        return img.set("clave", texto)

    def mapa(img):
        referencia = ee.Image(referencias.filter(ee.Filter.And(
            ee.Filter.eq("orbita", img.get("relativeOrbitNumber_start")),
            ee.Filter.eq("pasada", ee.String(img.get("orbitProperties_pass")).slice(0, 1)),
            ee.Filter.eq("anio_referencia", plan.get(img.get("clave"))))).first())
        antes = referencia.select("vh").divide(100)
        despues = img.select("VH")
        obs = despues.mask().gt(0).And(antes.mask().gt(0))
        agua = (despues.divide(antes).gt(p["umbral_cociente"]).And(despues.lt(antes))
                .And(apta).And(obs))
        return agua.rename("agua").toByte().addBands(obs.rename("obs").toByte())

    def semana(datos):
        datos = ee.Dictionary(datos)
        imagenes = (s1.filterDate(ee.Date(datos.get("inicio_ms")), ee.Date(datos.get("fin_ms")))
                    .filterBounds(region).map(con_clave))
        usadas = imagenes.filter(ee.Filter.inList("clave", validas))
        mapas = usadas.map(mapa).merge(ee.ImageCollection([vacio]))
        agua = mapas.select("agua").max().unmask(0, False).selfMask()
        agua = agua.updateMask(agua.connectedPixelCount(minimo, True).gte(minimo)).unmask(0, False)
        obs = mapas.select("obs").max().unmask(0, False)
        capas = ee.Image.cat([agua.multiply(obs).multiply(area).rename("agua_m2"),
                              obs.multiply(area).rename("observada_m2"), area.rename("total_m2")])
        sumas = capas.reduceRegions(collection=provincias, reducer=ee.Reducer.sum(), crs="EPSG:4326",
                                    crsTransform=TRANSFORMACION, tileScale=4)

        def fila(entidad):
            geometria = entidad.geometry()
            n_usadas = usadas.filterBounds(geometria).size()
            # Las tablas exportadas como asset no admiten geometría nula: se guarda el centroide.
            return ee.Feature(geometria.centroid(ee.ErrorMargin(1000)), {
                "provincia_cod": entidad.get("provincia_cod"), "anio": datos.get("anio"),
                "semana_epi": datos.get("semana_epi"), "inicio": datos.get("inicio"), "fin": datos.get("fin"),
                "agua_m2": entidad.get("agua_m2"), "observada_m2": entidad.get("observada_m2"),
                "total_m2": entidad.get("total_m2"), "n_imagenes": n_usadas,
                "n_sin_referencia": imagenes.filterBounds(geometria).size().subtract(n_usadas),
                "metodo": METODO})

        return sumas.map(fila)

    tabla = ee.FeatureCollection(ee.List(lista).map(semana)).flatten()
    return ee.batch.Export.table.toAsset(collection=tabla, description=f"hidrovigia_agua_{anio}",
                                         assetId=ctx.ruta(f"agua_{anio}"))


def actualizar(ctx, tareas):
    for t in tareas.values():
        if t.get("cerrada"):
            continue
        operacion = ctx.operacion(t["id"])
        meta = operacion.get("metadata", {})
        t["estado"] = meta.get("state", t.get("estado"))
        t["eecu_s"] = meta.get("batchEecuUsageSeconds")
        t["inicio_utc"] = meta.get("startTime")
        t["fin_utc"] = meta.get("endTime")
        if operacion.get("error"):
            t["error"] = operacion["error"].get("message")
        t["cerrada"] = t["estado"] in TERMINALES


def comprobar_relanzamiento(nombre, tarea, relanzar):
    """Una tarea que falló o se canceló en una ejecución anterior solo se repite si se pide."""
    if tarea and tarea.get("estado") in {"FAILED", "CANCELLED"} and not relanzar:
        raise ValueError(f"{nombre} terminó en {tarea['estado']} en una ejecución anterior "
                         f"({tarea.get('error') or 'sin mensaje'}); repetir con --relanzar para lanzarla de nuevo")


def lanzar(tarea, nombre, estado):
    if nombre in estado["tareas"]:
        estado.setdefault("historial", []).append({"nombre": nombre, **estado["tareas"][nombre]})
    tarea.start()
    estado["tareas"][nombre] = {"id": tarea.id, "metodo": METODO, "lanzada_utc": ahora(), "estado": "PENDING"}
    print(f"Lanzada en Earth Engine: {nombre}", flush=True)


# --- Subcomandos ----------------------------------------------------------------------------

def simplificar(provincias):
    salida = []
    for p in provincias:
        geometria = p["geometria"].simplify(PARAMETROS["simplificacion_grados"], preserve_topology=True)
        if not geometria.is_valid or geometria.is_empty:
            raise ValueError(f"La simplificación invalida la geometría de {p['provincia_cod']}")
        salida.append({**p, "geometria": geometria})
    return salida


def zonas_de(simplificadas, margen=0.02):
    """Rectángulos de búsqueda de imágenes: continente y Galápagos por separado."""
    zonas = {}
    for nombre, grupo in (("continente", [p for p in simplificadas if p["provincia_cod"] != GALAPAGOS]),
                          ("galapagos", [p for p in simplificadas if p["provincia_cod"] == GALAPAGOS])):
        cajas = [p["geometria"].bounds for p in grupo]
        zonas[nombre] = [round(min(c[0] for c in cajas) - margen, 2), round(min(c[1] for c in cajas) - margen, 2),
                         round(max(c[2] for c in cajas) + margen, 2), round(max(c[3] for c in cajas) + margen, 2)]
    return zonas


def geojson(simplificadas):
    coleccion = {"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {"provincia_cod": p["provincia_cod"], "provincia": p["provincia"]},
         "geometry": mapping(p["geometria"])} for p in simplificadas]}
    return (json.dumps(coleccion, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


def leer_estado(directorio):
    ruta = directorio / "estado.json"
    if not ruta.is_file():
        raise ValueError("Falta estado.json: ejecutar preparar")
    estado = leer_json(ruta)
    if estado.get("metodo") != METODO:
        raise ValueError("estado.json corresponde a otro método; usar otro directorio y mover antes los "
                         f"assets de la carpeta {CARPETA} de Earth Engine, que es común a todos")
    return estado


def _preparar(directorio, fin=None, geo=GEO, ctx=None):
    provincias = cargar_provincias(geo / "limites_provincias.geojson", geo / "catalogo_provincias.csv")
    simplificadas = simplificar(provincias)
    contenido = geojson(simplificadas)
    huella_fuente = hashlib.sha256(contenido).hexdigest()
    ruta_estado = directorio / "estado.json"
    if ruta_estado.is_file():
        estado = leer_estado(directorio)
        if estado["provincias"]["sha256"] != huella_fuente:
            raise ValueError("Los límites provinciales cambiaron desde que se fijó el corte; usar otro directorio "
                             f"y mover antes los assets de la carpeta {CARPETA} de Earth Engine")
        if fin and date.fromisoformat(estado["periodo"]["fin"]) != fin:
            raise ValueError("El corte ya está fijado en estado.json con otra fecha")
    ruta_geo = directorio / "provincias_simplificadas.geojson"
    if not ruta_geo.is_file() or sha256(ruta_geo) != huella_fuente:
        escribir_bytes(ruta_geo, contenido)
    ctx = ctx or EarthEngine()
    if not ruta_estado.is_file():
        zonas = zonas_de(simplificadas)
        ee = ctx.ee
        region = region_ee(ee, zonas)
        hoy = datetime.now(timezone.utc).date()
        consulta = coleccion_s1(ee).filterBounds(region).filterDate(
            ee.Date(ms_local(date(PRIMER_ANIO, 1, 1))), ee.Date(ms_local(hoy + timedelta(days=1))))
        datos = ee.Dictionary({"t": consulta.aggregate_array("system:time_start"),
                               "o": consulta.aggregate_array("relativeOrbitNumber_start"),
                               "p": consulta.aggregate_array("orbitProperties_pass")}).getInfo()
        fechas = [fecha_local(t) for t in datos["t"]]
        ultima = max(fechas)
        fin = fin or fijar_fin(ultima, hoy)
        if fin.weekday() != 5 or fin > ultima:
            raise ValueError("El fin debe ser un sábado con imágenes ya disponibles")
        conteos = Counter((o, p[0], f.year) for f, o, p in zip(fechas, datos["o"], datos["p"]) if f <= fin)
        grupos = semanas(INICIO, fin)
        anios = set().union(*(anios_calendario(lista) for lista in grupos.values()))
        claves, referencias = plan_referencias(conteos, anios)
        por_anio = {str(a): sum(date.fromisoformat(l[0]["inicio"]) <= f <= date.fromisoformat(l[-1]["fin"])
                                for f in fechas) for a, l in grupos.items()}
        sin_ref = {k: conteos[(int(k.split("_")[0]), k.split("_")[1], int(k.split("_")[2]))]
                   for k, v in claves.items() if v is None}
        estado = {
            "metodo": METODO, "parametros": PARAMETROS,
            "periodo": {"inicio": INICIO.isoformat(), "fin": fin.isoformat()},
            "corte": {"fijado_utc": ahora(), "ultima_adquisicion_local": ultima.isoformat(),
                      "retraso_dias": RETRASO_DIAS},
            "provincias": {"sha256": huella_fuente, "zonas": zonas},
            "plan": {"claves": claves, "imagenes_sin_referencia": sin_ref,
                     "imagenes_por_anio": por_anio,
                     "conteos": {clave(*k): n for k, n in sorted(conteos.items())},
                     "referencias": [{"orbita": o, "pasada": p, "anio_referencia": a, "imagenes": n,
                                      "nombre": nombre_referencia(o, p, a)}
                                     for (o, p, a), n in sorted(referencias.items())]},
            "tareas": {},
        }
        guardar_json(ruta_estado, estado)
        print(f"Corte fijado: {fin} ({len(referencias)} referencias, "
              f"{sum(len(l) for l in grupos.values())} semanas)", flush=True)
    estado = leer_estado(directorio)
    actualizar(ctx, estado["tareas"])
    ctx.crear("", "FOLDER")
    ctx.crear("referencias", "IMAGE_COLLECTION")
    asegurar_provincias(ctx, estado, simplificadas, huella_fuente, lanzar_si_falta=True)
    guardar_json(ruta_estado, estado)
    return estado


def asegurar_provincias(ctx, estado, simplificadas=None, huella_fuente=None, lanzar_si_falta=False):
    """True si la tabla de provincias existe y corresponde a los límites locales."""
    if ctx.asset("provincias") is not None:
        props = ctx.propiedades_tabla("provincias", ["fuente_sha256", "metodo"])
        if props != {"fuente_sha256": estado["provincias"]["sha256"], "metodo": METODO}:
            raise ValueError("La tabla de provincias en Earth Engine no corresponde a los límites locales")
        return True
    if accion(False, estado["tareas"].get("provincias")) == "lanzar" and lanzar_si_falta:
        lanzar(tabla_provincias(ctx, simplificadas, huella_fuente), "provincias", estado)
    return False


def referencia_lista(ctx, nombre):
    meta = ctx.asset(nombre)
    if meta is None:
        return False
    if meta.get("properties", {}).get("metodo") != METODO:
        raise ValueError(f"{nombre} existe en Earth Engine con otro método; borrarlo antes de seguir")
    return True


def tabla_lista(ctx, nombre):
    if ctx.asset(nombre) is None:
        return False
    if ctx.propiedades_tabla(nombre, ["metodo"]) != {"metodo": METODO}:
        raise ValueError(f"{nombre} existe en Earth Engine con otro método; borrarlo antes de seguir")
    return True


def _exportar(directorio, anios=None, esperar=False, ctx=None, dormir=time.sleep, relanzar=False):
    estado = leer_estado(directorio)
    grupos = semanas(date.fromisoformat(estado["periodo"]["inicio"]), date.fromisoformat(estado["periodo"]["fin"]))
    anios = sorted(anios or grupos)
    if set(anios) - set(grupos):
        raise ValueError(f"Años fuera del periodo: {sorted(set(anios) - set(grupos))}")
    ctx = ctx or EarthEngine()
    claves, zonas = estado["plan"]["claves"], estado["provincias"]["zonas"]
    ruta_estado = directorio / "estado.json"
    lanzadas = set()
    while True:
        actualizar(ctx, estado["tareas"])
        fallidas = {n: estado["tareas"][n].get("error") for n in lanzadas
                    if estado["tareas"][n]["estado"] in {"FAILED", "CANCELLED"}}
        if fallidas:
            guardar_json(ruta_estado, estado)
            raise ValueError(f"Tareas fallidas en Earth Engine: {fallidas}")
        provincias_ok = asegurar_provincias(ctx, estado)
        if not provincias_ok and accion(False, estado["tareas"].get("provincias")) == "lanzar":
            raise ValueError("Falta la tabla de provincias en Earth Engine: ejecutar preparar")
        pendientes = []
        for anio in anios:
            refs_ok = True
            for orbita, pasada, base in referencias_de(claves, anios_calendario(grupos[anio])):
                nombre = nombre_referencia(orbita, pasada, base)
                decision = accion(referencia_lista(ctx, nombre), estado["tareas"].get(nombre))
                if decision == "lanzar":
                    comprobar_relanzamiento(nombre, estado["tareas"].get(nombre), relanzar)
                    lanzar(tarea_referencia(ctx, orbita, pasada, base, zonas), nombre, estado)
                    lanzadas.add(nombre)
                    guardar_json(ruta_estado, estado)  # el id no se pierde si falla una consulta posterior
                refs_ok &= decision == "listo"
            nombre = f"agua_{anio}"
            decision = accion(tabla_lista(ctx, nombre), estado["tareas"].get(nombre))
            if decision == "listo":
                continue
            pendientes.append(anio)
            if decision == "lanzar" and refs_ok and provincias_ok:
                comprobar_relanzamiento(nombre, estado["tareas"].get(nombre), relanzar)
                lanzar(tarea_tabla(ctx, anio, grupos[anio], claves, zonas), nombre, estado)
                lanzadas.add(nombre)
                guardar_json(ruta_estado, estado)
        guardar_json(ruta_estado, estado)
        cuenta = Counter(t["estado"] for t in estado["tareas"].values())
        costos = resumen_costos(estado)
        print(f"{ahora()} tareas {dict(sorted(cuenta.items()))}; años pendientes {pendientes or 'ninguno'}; "
              f"{costos['medido_eecu_h']:.2f} EECU-h medidas", flush=True)
        if not pendientes or not esperar:
            break
        dormir(ESPERA)
    if costos["proyeccion_total_eecu_h"] is not None:
        print(f"Costo por imagen: referencias {costos['referencias_eecu_s_por_imagen']:.2f} EECU-s, "
              f"tablas {costos['tablas_eecu_s_por_imagen']:.2f} EECU-s; proyección para todo el periodo "
              f"{costos['proyeccion_total_eecu_h']:.1f} EECU-h", flush=True)
    return estado


def _descargar(directorio, ctx=None):
    estado = leer_estado(directorio)
    grupos = semanas(date.fromisoformat(estado["periodo"]["inicio"]), date.fromisoformat(estado["periodo"]["fin"]))
    ctx = ctx or EarthEngine()
    for anio, lista in sorted(grupos.items()):
        nombre = f"agua_{anio}"
        meta = ctx.asset(nombre)
        if meta is None:
            raise ValueError(f"{nombre} no existe en Earth Engine: completar exportar")
        ruta = directorio / "resultados" / f"{nombre}.json"
        if ruta.is_file() and leer_json(ruta).get("actualizado") == meta.get("updateTime"):
            continue
        datos = ctx.ee.FeatureCollection(ctx.ruta(nombre)).getInfo()
        filas = sorted((normalizar(f["properties"]) for f in datos["features"]),
                       key=lambda f: (f["provincia_cod"], f["semana_epi"]))
        try:
            validar_filas(filas, anio, lista)
        except ValueError:
            ruta.unlink(missing_ok=True)  # no mezclar una copia anterior con las tablas nuevas
            raise
        guardar_json(ruta, {"asset": f"{CARPETA}/{nombre}", "actualizado": meta.get("updateTime"),
                            "descargado_utc": ahora(), "filas": filas})
        print(f"Descargada {nombre}: {len(filas)} filas", flush=True)
    return estado


def _procesar(directorio, geo=GEO):
    estado = leer_estado(directorio)
    if sha256(directorio / "provincias_simplificadas.geojson") != estado["provincias"]["sha256"]:
        raise ValueError("provincias_simplificadas.geojson no corresponde al corte registrado")
    catalogo = {f["provincia_cod"]: f for f in leer_csv(geo / "catalogo_provincias.csv")}
    if sorted(catalogo) != CODIGOS:
        raise ValueError("El catálogo no contiene exactamente los 24 códigos provinciales")
    inicio, fin = date.fromisoformat(estado["periodo"]["inicio"]), date.fromisoformat(estado["periodo"]["fin"])
    grupos = semanas(inicio, fin)
    archivos = ["provincias_simplificadas.geojson"]
    series = defaultdict(list)
    actualizados = {}
    for anio, lista in sorted(grupos.items()):
        ruta = f"resultados/agua_{anio}.json"
        if not (directorio / ruta).is_file():
            raise ValueError(f"Falta {ruta}: ejecutar descargar")
        datos = leer_json(directorio / ruta)
        validar_filas(datos["filas"], anio, lista)
        actualizados[str(anio)] = datos["actualizado"]
        archivos.append(ruta)
        for fila in datos["filas"]:
            series[fila["provincia_cod"]].append(fila)
    salida, diferencias, resumen = [], {}, defaultdict(Counter)
    for cod in CODIGOS:
        serie = sorted(series[cod], key=lambda f: (f["anio"], f["semana_epi"]))
        for previa, actual in zip(serie, serie[1:]):
            if Week(previa["anio"], previa["semana_epi"], system="cdc") + 1 != Week(
                    actual["anio"], actual["semana_epi"], system="cdc"):
                raise ValueError(f"Semanas no consecutivas en {cod}: {previa['anio']}-{previa['semana_epi']}")
        totales = {f["total_m2"] for f in serie}
        if max(totales) - min(totales) > 1e-6 * max(totales):
            raise ValueError(f"El área total de {cod} cambia entre semanas")
        area_catalogo = float(catalogo[cod]["area_km2"])
        diferencias[cod] = round((serie[0]["total_m2"] / 1e6 - area_catalogo) / area_catalogo, 5)
        if abs(diferencias[cod]) > TOLERANCIA_AREA:
            raise ValueError(f"El área de {cod} en la malla difiere {diferencias[cod]:.2%} del catálogo")
        filas = [{"provincia_cod": cod, "provincia": catalogo[cod]["provincia"], "anio": f["anio"],
                  "semana_epi": f["semana_epi"], "fecha_inicio": f["inicio"], "fecha_fin": f["fin"],
                  "n_imagenes": f["n_imagenes"], "n_imagenes_sin_referencia": f["n_sin_referencia"],
                  "area_km2": f["total_m2"] / 1e6, "area_observada_km2": f["observada_m2"] / 1e6,
                  "area_agua_km2": f["agua_m2"] / 1e6} for f in serie]
        for fila in imputar(filas, PARAMETROS["cobertura_minima"]):
            resumen[str(fila["anio"])][fila["estado"]] += 1
            salida.append({**fila, **{c: decimal(fila[c], 3) for c in ("area_km2", "area_observada_km2",
                                                                         "area_agua_km2", "cobertura_pct")},
                           "pct_agua_observado": decimal(fila["pct_agua_observado"], 4),
                           "pct_agua": decimal(fila["pct_agua"], 4),
                           "agua_imputada": "" if fila["agua_imputada"] is None else str(fila["agua_imputada"]).lower(),
                           "semana_origen": fila["semana_origen"] or "",
                           "semanas_desde_observacion": "" if fila["semanas_desde_observacion"] is None
                           else fila["semanas_desde_observacion"]})
    for anio in sorted(grupos):
        if not any(f["agua_m2"] > 0 for serie in series.values() for f in serie if f["anio"] == anio):
            raise ValueError(f"En {anio} ninguna semana tiene agua detectada: revisar las máscaras")
    escribir_csv(directorio / "agua_semanal.csv", CAMPOS, salida)
    tareas = estado["tareas"]
    escribir_csv(directorio / "referencias.csv",
                 ["orbita", "pasada", "anio_referencia", "imagenes", "estado_tarea", "eecu_s"],
                 [{**{k: r[k] for k in ("orbita", "pasada", "anio_referencia", "imagenes")},
                   "estado_tarea": tareas.get(r["nombre"], {}).get("estado", ""),
                   "eecu_s": decimal(tareas.get(r["nombre"], {}).get("eecu_s"), 1)}
                  for r in estado["plan"]["referencias"]])
    archivos += ["agua_semanal.csv", "referencias.csv"]
    ultima = Week.fromdate(fin, system="cdc")
    primer_anio = min([r["anio_referencia"] for r in estado["plan"]["referencias"]] + [inicio.year])
    costos = resumen_costos(estado)
    control = {
        "generado_utc": ahora(),
        "fuente": {"coleccion": COLECCION, "plataforma": "Google Earth Engine",
                   "descripcion": "Sentinel-1 SAR GRD, modo IW, retrodispersión VH en dB",
                   "atribucion": f"Contiene datos modificados de Copernicus Sentinel ({primer_anio}–{fin.year})",
                   "agua_permanente": "JRC Global Surface Water 1.4 (Pekel et al., 2016)",
                   "dem": "HydroSHEDS, DEM condicionado de 3 segundos (Lehner et al., 2008)",
                   "guia": "UN-SPIDER Recommended Practice: flood mapping and damage assessment "
                           "using Sentinel-1 SAR data in Google Earth Engine"},
        "metodo": {**PARAMETROS, "huella": METODO},
        "periodo": {"inicio": inicio.isoformat(), "fin": fin.isoformat(),
                    "ultima_semana_completa": {"anio": ultima.year, "semana_epi": ultima.week}},
        "corte": estado["corte"],
        "earth_engine": {"carpeta": CARPETA, "tablas_actualizadas": actualizados,
                         "referencias": len(estado["plan"]["referencias"]),
                         "imagenes_sin_referencia": estado["plan"]["imagenes_sin_referencia"],
                         "eecu_horas_medidas": round(costos["medido_eecu_h"], 3)},
        "controles": {"filas": len(salida), "semanas": sum(len(l) for l in grupos.values()),
                      "estados_por_anio": {a: dict(sorted(c.items())) for a, c in sorted(resumen.items())},
                      "diferencia_area_relativa": diferencias},
        "dependencias": {p: version(p) for p in ("earthengine-api", "shapely", "pyproj", "epiweeks", "filelock")},
        "archivos": {ruta: huella(directorio / ruta) for ruta in archivos},
    }
    guardar_json(directorio / "control.json", control)
    print(f"Sentinel-1 procesado: {len(salida)} filas; última semana completa "
          f"{etiqueta(ultima.year, ultima.week)}", flush=True)
    return control


def validar_control(directorio):
    control = leer_json(directorio / "control.json")
    for ruta, esperada in control["archivos"].items():
        if huella(directorio / ruta) != esperada:
            raise ValueError(f"{ruta} cambió después de procesar; repetir el procesamiento")
    return control


def _cargar(directorio):
    control = validar_control(directorio)
    return hdfs.cargar(directorio, [*control["archivos"], "control.json"], "control.json", "/raw/sentinel")


def ejecutar(accion_cli, directorio, **opciones):
    directorio = Path(directorio).resolve()
    directorio.mkdir(parents=True, exist_ok=True)
    with FileLock(directorio / ".descarga.lock", timeout=0):
        return {"preparar": _preparar, "exportar": _exportar, "descargar": _descargar,
                "procesar": _procesar, "cargar": _cargar}[accion_cli](directorio, **opciones)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("accion", choices=["preparar", "exportar", "descargar", "procesar", "cargar"])
    parser.add_argument("--directorio", type=Path, default=RAIZ / "data/sentinel")
    parser.add_argument("--fin", type=date.fromisoformat,
                        help="Sábado de la última semana (AAAA-MM-DD); por defecto, la última ya ingerida")
    parser.add_argument("--anios", type=int, nargs="+", help="Años epidemiológicos a exportar")
    parser.add_argument("--esperar", action="store_true", help="Esperar a que terminen las tareas")
    parser.add_argument("--relanzar", action="store_true",
                        help="Repetir tareas que fallaron o se cancelaron en ejecuciones anteriores")
    args = parser.parse_args(argv)
    if args.fin and args.accion != "preparar":
        parser.error("--fin solo se usa con preparar")
    if (args.anios or args.esperar or args.relanzar) and args.accion != "exportar":
        parser.error("--anios, --esperar y --relanzar solo se usan con exportar")
    opciones = {"preparar": {"fin": args.fin},
                "exportar": {"anios": args.anios, "esperar": args.esperar, "relanzar": args.relanzar}}
    try:
        ejecutar(args.accion, args.directorio, **opciones.get(args.accion, {}))
    except (OSError, ValueError, KeyError, json.JSONDecodeError, BloqueoOcupado) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    except Exception as error:  # errores de Earth Engine
        if type(error).__name__ != "EEException":
            raise
        print(f"Error de Earth Engine: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
