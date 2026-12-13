"""Servidor local del portal y API de solo lectura para los datos de HDFS."""

import gzip
import json
from functools import lru_cache
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import calendario
from datos import (ENFERMEDADES, ErrorHdfs, cargar_alertas, cargar_geometria,
                   cargar_metricas, cargar_serie, corte_provincial)


PORTAL = Path(__file__).with_name("portal.html")
FUENTE = PORTAL.with_name("urbanist.ttf")
FONDO = PORTAL.with_name("cotopaxi.jpg")
AMAZONIA = PORTAL.with_name("napo.jpg")


def obtener_corte(parametros):
    enfermedad = parametros.get("enfermedad", "dengue")
    if enfermedad not in ENFERMEDADES:
        raise ValueError("Enfermedad desconocida.")

    alertas = cargar_alertas()
    datos = alertas.loc[alertas["enfermedad"] == enfermedad]
    if datos.empty:
        return {"reproducciones": [], "semanas": [], "alertas": []}

    reproducciones = datos.groupby("reproduccion_id")["_modificado"].max().sort_values(ascending=False).index.tolist()
    reproduccion = parametros.get("reproduccion")
    if reproduccion not in reproducciones:
        reproduccion = reproducciones[0]

    semanas = sorted(set(datos.loc[datos["reproduccion_id"] == reproduccion, ["anio", "semana_epi"]]
                         .itertuples(index=False, name=None)), reverse=True)
    por_etiqueta = {calendario.etiqueta(*semana): semana for semana in semanas}
    semana = por_etiqueta.get(parametros.get("semana"), semanas[0])
    corte = corte_provincial(alertas, reproduccion, enfermedad, semana).drop_duplicates("provincia_cod")
    return {
        "reproducciones": reproducciones,
        "reproduccion": reproduccion,
        "semanas": list(por_etiqueta),
        "semana": calendario.etiqueta(*semana),
        "fecha": calendario.inicio_semana(*semana).isoformat(),
        "alertas": corte[["provincia_cod", "nivel", "probabilidad", "modelo"]].to_dict("records"),
    }


def obtener_serie(parametros):
    provincia = parametros.get("provincia")
    enfermedad = parametros.get("enfermedad")
    longitud = parametros.get("ventana")
    if provincia not in cargar_geometria() or enfermedad not in ENFERMEDADES or longitud not in {"26", "52", "104"}:
        raise ValueError("Elige una provincia, una enfermedad y una ventana válidas.")
    semana = calendario.leer_etiqueta(parametros.get("semana", ""))
    datos = cargar_serie(provincia, enfermedad, semana, int(longitud))
    return datos.to_json(orient="records", date_format="iso")


def acepta_gzip(cabecera):
    for opcion in cabecera.lower().split(","):
        nombre, _, parametro = opcion.partition(";")
        if nombre.strip() == "gzip":
            if not parametro:
                return True
            try:
                return 0 < float(parametro.strip().removeprefix("q=")) <= 1
            except ValueError:
                return False
    return False


@lru_cache(maxsize=8)
def comprimir(contenido):
    return gzip.compress(contenido, compresslevel=4, mtime=0)


class Portal(BaseHTTPRequestHandler):
    def responder(self, contenido, tipo, estado=HTTPStatus.OK, cache="no-store"):
        self.send_response(estado)
        self.send_header("Content-Type", tipo)
        if len(contenido) >= 1024 and tipo.startswith(("text/", "application/json")):
            self.send_header("Vary", "Accept-Encoding")
            if acepta_gzip(self.headers.get("Accept-Encoding", "")):
                contenido = comprimir(contenido)
                self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(contenido)))
        self.send_header("Cache-Control", cache)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        try:
            self.wfile.write(contenido)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def responder_json(self, datos, estado=HTTPStatus.OK):
        self.responder(json.dumps(datos, ensure_ascii=False, allow_nan=False).encode(), "application/json", estado)

    def do_GET(self):
        url = urlsplit(self.path)
        parametros = {k: v[0] for k, v in parse_qs(url.query).items()}
        try:
            if url.path == "/":
                self.responder(PORTAL.read_bytes(), "text/html; charset=utf-8")
            elif url.path == "/urbanist.ttf":
                self.responder(FUENTE.read_bytes(), "font/ttf", cache="public, max-age=3600")
            elif url.path == "/cotopaxi.jpg":
                self.responder(FONDO.read_bytes(), "image/jpeg", cache="public, max-age=86400")
            elif url.path == "/napo.jpg":
                self.responder(AMAZONIA.read_bytes(), "image/jpeg", cache="public, max-age=86400")
            elif url.path == "/salud":
                self.responder_json({"estado": "ok"})
            elif url.path == "/api/geografia":
                self.responder_json(cargar_geometria())
            elif url.path == "/api/metricas":
                self.responder_json(cargar_metricas())
            elif url.path == "/api/corte":
                self.responder_json(obtener_corte(parametros))
            elif url.path == "/api/serie":
                self.responder(obtener_serie(parametros).encode(), "application/json")
            else:
                self.responder_json({"error": "Ruta desconocida."}, HTTPStatus.NOT_FOUND)
        except ErrorHdfs as error:
            self.responder_json({"error": str(error)}, HTTPStatus.SERVICE_UNAVAILABLE)
        except ValueError as error:
            self.responder_json({"error": str(error)}, HTTPStatus.BAD_REQUEST)


if __name__ == "__main__":
    with ThreadingHTTPServer(("0.0.0.0", 8501), Portal) as servidor:
        servidor.serve_forever()
