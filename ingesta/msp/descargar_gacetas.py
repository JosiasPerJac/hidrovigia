"""Descarga e inventaría gacetas MSP de vectoriales y zoonóticas de 2020 a 2026."""

import argparse
import csv
import hashlib
from http.client import HTTPException
import json
import logging
import socket
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pypdf import PdfReader
from pypdf.errors import PyPdfError
from filelock import FileLock, Timeout as BloqueoOcupado

from ingesta.msp.fuentes import SERIES, extraer_gacetas, extraer_indices, normalizar_url


RAIZ = Path(__file__).resolve().parents[2]
MAX_PDF = 50 * 1024 * 1024


def ahora():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sha256(ruta):
    with ruta.open("rb") as entrada:
        return hashlib.file_digest(entrada, "sha256").hexdigest()


def guardar_json(ruta, datos):
    temporal = ruta.with_name(f".{ruta.name}.{uuid.uuid4().hex}.tmp")
    try:
        temporal.write_text(json.dumps(datos, ensure_ascii=False, allow_nan=False, indent=2) + "\n", encoding="utf-8")
        temporal.replace(ruta)
    finally:
        temporal.unlink(missing_ok=True)


class RedireccionOficial(urllib.request.HTTPRedirectHandler):
    def __init__(self, validar):
        self.validar = validar

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        self.validar(newurl)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


class Almacen:
    def __init__(self, directorio, permitir_local=False):
        self.directorio = Path(directorio).resolve()
        self.permitir_local = permitir_local
        for nombre in ("pdf", "paginas", "cache", "ejecuciones", "temporales"):
            (self.directorio / nombre).mkdir(parents=True, exist_ok=True)

    def validar_url(self, url):
        if self.permitir_local:
            partes = urlsplit(url)
            if partes.scheme == "http" and partes.hostname == "127.0.0.1" and not partes.username:
                return
        normalizar_url(url)

    def abrir(self, url, cabeceras=None):
        self.validar_url(url)
        headers = {"User-Agent": "HidroVigia/1.0 (ingesta academica)", **(cabeceras or {})}
        for intento in range(3):
            try:
                opener = urllib.request.build_opener(RedireccionOficial(self.validar_url))
                return opener.open(urllib.request.Request(url, headers=headers), timeout=45)
            except urllib.error.HTTPError as error:
                if error.code not in {429, 500, 502, 503, 504} or intento == 2:
                    raise
                espera = error.headers.get("Retry-After", "")
                espera = min(int(espera), 10) if espera.isdigit() else 2 ** intento
                error.close()
            except (urllib.error.URLError, TimeoutError, socket.timeout, ConnectionError, HTTPException):
                if intento == 2:
                    raise
                espera = 2 ** intento
            time.sleep(espera)

    def pagina(self, url):
        with self.abrir(url, {"Accept": "text/html"}) as respuesta:
            try:
                contenido = respuesta.read(5 * 1024 * 1024 + 1)
            except (HTTPException, ConnectionError) as error:
                raise urllib.error.URLError(f"Lectura del índice interrumpida: {error}") from error
            if len(contenido) > 5 * 1024 * 1024 or b"<html" not in contenido.lower():
                raise ValueError("Respuesta del índice no reconocida como HTML")
            resumen = hashlib.sha256(contenido).hexdigest()
            ruta = self.directorio / "paginas" / f"{resumen}.html"
            if not ruta.exists() or sha256(ruta) != resumen:
                ruta.write_bytes(contenido)
            return contenido.decode("utf-8"), {
                "url": url, "url_final": respuesta.url, "consultado_utc": ahora(),
                "sha256": resumen, "ruta": ruta.relative_to(self.directorio).as_posix(),
            }

    def ruta_cache(self, url):
        return self.directorio / "cache" / (hashlib.sha256(url.encode()).hexdigest() + ".json")

    def cache_valida(self, url):
        try:
            datos = json.loads(self.ruta_cache(url).read_text(encoding="utf-8"))
            resumen = datos["sha256"]
            if (datos["url"] != url or len(resumen) != 64
                    or any(c not in "0123456789abcdef" for c in resumen)
                    or datos["ruta"] != f"pdf/{resumen}.pdf"):
                return None
            ruta = self.directorio / datos["ruta"]
            return datos if ruta.is_file() and sha256(ruta) == resumen else None
        except (OSError, KeyError, TypeError, ValueError):
            return None


def descargar_pdf(url, almacen):
    cache = almacen.cache_valida(url)
    headers = {"Accept": "application/pdf"}
    if cache:
        if cache.get("etag"):
            headers["If-None-Match"] = cache["etag"]
        if cache.get("last_modified"):
            headers["If-Modified-Since"] = cache["last_modified"]
    temporal = almacen.directorio / "temporales" / (uuid.uuid4().hex + ".pdf")
    try:
        try:
            respuesta = almacen.abrir(url, headers)
        except urllib.error.HTTPError as error:
            if error.code == 304 and cache:
                error.close()
                return {**cache, "estado": "descargado", "http_estado": 304, "consultado_utc": ahora()}
            raise
        with respuesta, temporal.open("wb") as salida:
            total = 0
            while bloque := respuesta.read(1024 * 1024):
                total += len(bloque)
                if total > MAX_PDF:
                    raise ValueError("El PDF supera el límite de 50 MiB")
                salida.write(bloque)
            url_final = respuesta.url
            etag = respuesta.headers.get("ETag")
            last_modified = respuesta.headers.get("Last-Modified")
        with temporal.open("rb") as entrada:
            if not entrada.read(1024).lstrip().startswith(b"%PDF-"):
                raise ValueError("La respuesta no contiene un PDF")
        lector = PdfReader(temporal)
        if lector.is_encrypted or len(lector.pages) == 0:
            raise ValueError("PDF cifrado o sin páginas")
        paginas = len(lector.pages)
        resumen = sha256(temporal)
        ruta = almacen.directorio / "pdf" / f"{resumen}.pdf"
        if not ruta.exists() or sha256(ruta) != resumen:
            temporal.replace(ruta)
        datos = {"url": url, "url_final": url_final,
                 "nombre_original": unquote(Path(urlsplit(url).path).name),
                 "estado": "descargado", "sha256": resumen, "bytes": total, "paginas": paginas,
                 "ruta": ruta.relative_to(almacen.directorio).as_posix(),
                 "descargado_utc": ahora(), "consultado_utc": ahora(), "http_estado": 200,
                 "etag": etag, "last_modified": last_modified}
        guardar_json(almacen.ruta_cache(url), datos)
        return datos
    except urllib.error.HTTPError as error:
        codigo = error.code
        error.close()
        return {"url": url, "estado": "error_http", "http_estado": codigo, "error": str(error), "consultado_utc": ahora()}
    except (urllib.error.URLError, TimeoutError, socket.timeout, ConnectionError, HTTPException) as error:
        return {"url": url, "estado": "error_red", "error": str(error), "consultado_utc": ahora()}
    except (ValueError, PyPdfError) as error:
        return {"url": url, "estado": "pdf_invalido", "error": str(error), "consultado_utc": ahora()}
    finally:
        temporal.unlink(missing_ok=True)


def completar_inventario(filas, series, anios, indices_fallidos):
    """Huecos solo hasta la mayor semana enlazada del año, entre ambas colecciones."""
    resultado = list(filas)
    presentes = {(f["serie"], f["anio"], f["semana_epi"]) for f in filas}
    for anio in anios:
        ultima = max((f["semana_epi"] for f in filas if f["anio"] == anio), default=0)
        for serie in series:
            for semana in (range(1, ultima + 1) if ultima else [None]):
                if (serie, anio, semana) in presentes:
                    continue
                estado = "indice_no_disponible" if (serie, anio) in indices_fallidos else "sin_enlace_en_indices"
                resultado.append({"serie": serie, "anio": anio, "semana_epi": semana, "estado": estado})
    return sorted(resultado, key=lambda f: (f["serie"], f["anio"], f["semana_epi"] or 0, f.get("url", "")))


def guardar_csv(ruta, filas, campos):
    temporal = ruta.with_name(f".{ruta.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temporal.open("w", encoding="utf-8", newline="") as salida:
            escritor = csv.DictWriter(salida, fieldnames=campos, extrasaction="ignore")
            escritor.writeheader()
            escritor.writerows(filas)
        temporal.replace(ruta)
    finally:
        temporal.unlink(missing_ok=True)


def _ejecutar_sin_bloqueo(directorio, series, anios, hilos=3):
    almacen = Almacen(directorio)
    inicio = ahora()
    paginas, errores_indices, descartados, enlaces = [], [], [], []
    indices_fallidos = set()
    for serie in series:
        try:
            html, recibo = almacen.pagina(SERIES[serie])
            paginas.append({"serie": serie, **recibo})
            indices = extraer_indices(html, recibo["url_final"])
        except (OSError, ValueError) as error:
            indices = {}
            errores_indices.append({"serie": serie, "url": SERIES[serie], "error": str(error)})
        for anio in anios:
            try:
                if anio not in indices:
                    raise ValueError("El índice general no aporta un enlace para este año")
                html, recibo = almacen.pagina(indices[anio])
                paginas.append({"serie": serie, "anio": anio, **recibo})
                filas, omitidos = extraer_gacetas(html, recibo["url_final"], serie, anio)
                enlaces.extend(filas)
                descartados.extend({"serie": serie, "anio": anio, **f} for f in omitidos)
                if not filas:
                    raise ValueError("El índice anual no aporta gacetas interpretables")
                print(f"Índice {serie} {anio}: {len(filas)} enlaces distintos", flush=True)
            except (OSError, ValueError) as error:
                indices_fallidos.add((serie, anio))
                errores_indices.append({"serie": serie, "anio": anio, "url": indices.get(anio), "error": str(error)})
    urls = sorted({f["url"] for f in enlaces})
    descargas = {}
    print(f"Comprobando {len(urls)} URL de PDF con {hilos} conexiones como máximo", flush=True)
    with ThreadPoolExecutor(max_workers=hilos) as pool:
        futuros = {pool.submit(descargar_pdf, url, almacen): url for url in urls}
        for n, futuro in enumerate(as_completed(futuros), 1):
            url = futuros[futuro]
            descargas[url] = futuro.result()
            if n % 20 == 0 or n == len(urls):
                conteo = Counter(d["estado"] for d in descargas.values())
                print(f"PDF {n}/{len(urls)}: {dict(conteo)}", flush=True)
    filas = completar_inventario([{**f, **descargas[f["url"]]} for f in enlaces], series, anios, indices_fallidos)
    compartidos = defaultdict(set)
    for f in filas:
        if f.get("sha256"):
            compartidos[f["sha256"]].add((f["serie"], f["anio"], f["semana_epi"]))
    alertas = [{"sha256": sha, "etiquetas": sorted(etiquetas)} for sha, etiquetas in compartidos.items() if len(etiquetas) > 1]
    fallos_descarga = any(d["estado"] != "descargado" for d in descargas.values())
    ambiguos = any(f["motivo"] not in {"otra_coleccion"} for f in descartados)
    inventario = {
        "iniciado_utc": inicio, "finalizado_utc": ahora(), "anios": anios, "series": series,
        "criterio_cobertura": "Huecos de SE1 hasta la mayor semana enlazada en los índices consultados de cada año; no es una comprobación del calendario epidemiológico",
        "semana_origen": "Etiqueta del índice MSP; pendiente de contrastar con el contenido del PDF antes de extraer casos",
        "paginas": paginas, "errores_indices": errores_indices, "enlaces_descartados": descartados,
        "pdf_con_varias_etiquetas": alertas, "gacetas": filas,
        "resumen": dict(Counter(f["estado"] for f in filas)),
    }
    ejecucion = almacen.directorio / "ejecuciones" / (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8] + ".json")
    guardar_json(ejecucion, inventario)
    guardar_json(almacen.directorio / "inventario.json", inventario)
    campos = ["serie", "anio", "semana_epi", "estado", "url", "indice_url", "nombre_original",
              "ruta", "sha256", "bytes", "paginas", "descargado_utc", "consultado_utc", "http_estado", "error"]
    guardar_csv(almacen.directorio / "inventario.csv", filas, campos)
    guardar_csv(almacen.directorio / "faltantes.csv", [f for f in filas if f["estado"] != "descargado"], campos)
    print(f"Inventario guardado: {almacen.directorio / 'inventario.json'}; {inventario['resumen']}")
    return 1 if errores_indices or fallos_descarga or ambiguos else 0


def ejecutar(directorio, series, anios, hilos=3):
    directorio = Path(directorio).resolve()
    directorio.mkdir(parents=True, exist_ok=True)
    # Una sola ejecución publica recibos e inventarios en cada directorio.
    # El bloqueo nativo se libera incluso si el proceso termina inesperadamente.
    with FileLock(directorio / ".descarga.lock", timeout=0):
        return _ejecutar_sin_bloqueo(directorio, series, anios, hilos)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directorio", type=Path, default=RAIZ / "data/msp")
    parser.add_argument("--anios", nargs="+", type=int, choices=range(2020, 2027), default=list(range(2020, 2027)))
    parser.add_argument("--series", nargs="+", choices=SERIES, default=list(SERIES))
    parser.add_argument("--hilos", type=int, choices=range(1, 5), default=3)
    args = parser.parse_args()
    logging.getLogger("pypdf").setLevel(logging.ERROR)
    try:
        return ejecutar(args.directorio, sorted(set(args.series)), sorted(set(args.anios)), args.hilos)
    except BloqueoOcupado:
        print("Error: otra descarga está usando este directorio; espera a que termine", file=sys.stderr)
        return 1
    except (OSError, ValueError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
