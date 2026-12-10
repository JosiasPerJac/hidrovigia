"""Apoyo de las pruebas de Spark: sesión local y un /raw sintético de dos provincias con sus controles."""

import csv
import hashlib
import json
import shutil
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

import calendario

PROVINCIAS = [
    {"provincia_cod": "01", "provincia": "AZUAY", "area_km2": "8000.0", "poblacion": "800000", "densidad_pob": "100.0"},
    {"provincia_cod": "09", "provincia": "GUAYAS", "area_km2": "16000.0", "poblacion": "4800000", "densidad_pob": "300.0"},
]
DESDE, HASTA = (2020, 49), (2021, 4)  # rango de /processed/casos y /processed/clima en las pruebas
SEMANAS_DENGUE = [(2020, 50), (2020, 52), (2021, 1), (2021, 3), (2021, 6)]  # 2021-SE06 queda fuera del rango
SEMANAS_LEPTO = [(2020, 53), (2021, 2)]
SEMANA_DENGUE_NO_VALIDADA = (2020, 51)
IMPUTADAS = {("01", 2020, 52): (2020, 51), ("09", 2021, 2): (2021, 1)}  # semana imputada -> semana de origen
COLUMNAS = {
    "msp": ["enfermedad", "provincia_cod", "provincia", "anio", "semana_epi", "casos_semana", "casos_acumulados",
            "metodo", "estado", "provincia_omitida", "sha256", "pagina"],
    "lluvia": ["provincia_cod", "provincia", "anio", "semana_epi", "fecha_inicio", "fecha_fin", "dias_con_dato",
               "estado", "lluvia_mm"],
    "clima": ["provincia_cod", "provincia", "anio", "semana_epi", "fecha_inicio", "fecha_fin", "dias_con_dato",
              "estado", "temp_media", "humedad_media"],
    "agua": ["provincia_cod", "provincia", "anio", "semana_epi", "fecha_inicio", "fecha_fin", "n_imagenes",
             "n_imagenes_sin_referencia", "area_km2", "area_observada_km2", "area_agua_km2", "cobertura_pct",
             "pct_agua_observado", "pct_agua", "agua_imputada", "semana_origen", "semanas_desde_observacion",
             "estado"],
}
ARCHIVOS = {"catalogo": "geo/catalogo_provincias.csv", "dengue": "msp/tablas/dengue.csv",
            "leptospirosis": "msp/tablas/leptospirosis.csv", "lluvia": "chirps/lluvia_semanal.csv",
            "clima": "clima/clima_semanal.csv", "agua": "sentinel/agua_semanal.csv"}


def dengue(cod, anio, semana):
    return (anio - 2000) * 1000 + semana * 10 + int(cod) % 10


def lepto(cod, anio, semana):
    return semana + int(cod)


def lluvia(cod, anio, semana):
    return round(semana * 1.5 + int(cod) + (anio - 2020) * 0.25, 3)


def agua(cod, anio, semana):
    return round(semana / 100 + int(cod) / 1000, 4)


def _semana(anio, semana):
    inicio = calendario.inicio_semana(anio, semana)
    fin = calendario.rango((anio, semana), (anio, semana))[0]["fecha_fin"]
    return inicio.isoformat(), fin.isoformat()


def tablas_raw():
    """Filas de cada tabla de /raw; las pruebas las modifican antes de escribirlas."""
    t = {"catalogo": [dict(p) for p in PROVINCIAS], "dengue": [], "leptospirosis": [], "lluvia": [], "clima": [],
         "agua": []}
    for p in PROVINCIAS:
        cod, nombre = p["provincia_cod"], p["provincia"]
        for anio, semana in SEMANAS_DENGUE + [SEMANA_DENGUE_NO_VALIDADA]:
            estado = "revision_negativa" if (anio, semana) == SEMANA_DENGUE_NO_VALIDADA else "ok"
            t["dengue"].append({"enfermedad": "dengue", "provincia_cod": cod, "provincia": nombre, "anio": anio,
                                "semana_epi": semana, "casos_semana": dengue(cod, anio, semana),
                                "casos_acumulados": "", "metodo": "tabla_publicada", "estado": estado,
                                "provincia_omitida": "False", "sha256": "0" * 64, "pagina": 1})
        for anio, semana in SEMANAS_LEPTO:
            t["leptospirosis"].append({"enfermedad": "leptospirosis", "provincia_cod": cod, "provincia": nombre,
                                       "anio": anio, "semana_epi": semana, "casos_semana": lepto(cod, anio, semana),
                                       "casos_acumulados": "", "metodo": "tabla_publicada", "estado": "ok",
                                       "provincia_omitida": "False", "sha256": "0" * 64, "pagina": 1})
        for s in calendario.rango((2020, 48), (2021, 5)):
            anio, semana = s["anio"], s["semana_epi"]
            inicio, fin = _semana(anio, semana)
            base = {"provincia_cod": cod, "provincia": nombre, "anio": anio, "semana_epi": semana,
                    "fecha_inicio": inicio, "fecha_fin": fin}
            t["lluvia"].append(dict(base, dias_con_dato=7, estado="completa", lluvia_mm=lluvia(cod, anio, semana)))
            origen = IMPUTADAS.get((cod, anio, semana))
            imputada = origen is not None
            t["agua"].append(dict(base, n_imagenes=0 if imputada else 2, n_imagenes_sin_referencia=0,
                                  area_km2=p["area_km2"], area_observada_km2=0 if imputada else 4000.0,
                                  area_agua_km2=0 if imputada else 4.0, cobertura_pct=0 if imputada else 50.0,
                                  pct_agua_observado="" if imputada else agua(cod, anio, semana),
                                  pct_agua=agua(cod, *origen) if imputada else agua(cod, anio, semana),
                                  agua_imputada="true" if imputada else "false",
                                  semana_origen="{}-SE{:02d}".format(*(origen or (anio, semana))),
                                  semanas_desde_observacion=1 if imputada else 0,
                                  estado="imputada" if imputada else "observada"))
            if (anio, semana) >= (2020, 49):
                incompleta = (cod, anio, semana) == ("09", 2020, 49)
                t["clima"].append(dict(base, dias_con_dato=5 if incompleta else 7,
                                       estado="incompleta" if incompleta else "completa",
                                       temp_media=round(20 + int(cod) / 10, 3),
                                       humedad_media=round(80 + semana / 10, 3)))
    return t


def _escribir_csv(ruta, columnas, filas):
    ruta.parent.mkdir(parents=True, exist_ok=True)
    with ruta.open("w", newline="", encoding="utf-8") as f:
        escritor = csv.DictWriter(f, fieldnames=columnas, lineterminator="\n")
        escritor.writeheader()
        escritor.writerows(filas)


def _huella(ruta):
    contenido = ruta.read_bytes()
    return {"bytes": len(contenido), "sha256": hashlib.sha256(contenido).hexdigest()}


def escribir_raw(raiz, tablas, columnas=None):
    """Escribe las tablas y los controles de cada ingesta con las huellas de lo escrito."""
    columnas = dict(COLUMNAS, **(columnas or {}))
    raiz = Path(raiz)
    for clave, relativa in ARCHIVOS.items():
        nombres = (["provincia_cod", "provincia", "area_km2", "poblacion", "densidad_pob"] if clave == "catalogo"
                   else columnas["msp"] if clave in ("dengue", "leptospirosis") else columnas[clave])
        _escribir_csv(raiz / relativa, nombres, tablas[clave])
    (raiz / "geo/metadatos.json").write_text(json.dumps(
        {"archivos": [dict(ruta="catalogo_provincias.csv", **_huella(raiz / ARCHIVOS["catalogo"]))]}))
    (raiz / "msp/tablas/control.json").write_text(json.dumps({"tablas_sha256": {
        n: _huella(raiz / "msp/tablas" / n)["sha256"] for n in ("dengue.csv", "leptospirosis.csv")}}))
    for clave in ("lluvia", "clima", "agua"):
        relativa = Path(ARCHIVOS[clave])
        (raiz / relativa.parent / "control.json").write_text(json.dumps(
            {"archivos": {relativa.name: _huella(raiz / relativa)}}))
    return raiz


class ConSpark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("pruebas-batch")
                     .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix="batch-"))
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.raw = self.dir / "raw"
        self.processed = self.dir / "processed"
        self.processed.mkdir()

    def uri(self, ruta):
        return "file://" + str(ruta)

    def leer(self, nombre):
        return self.spark.read.parquet(self.uri(self.processed / nombre))
