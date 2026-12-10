"""Lluvia diaria CHIRPS v3.0 final por provincia, con agregación a semana epidemiológica.

Lee de UCSB solo las filas de Ecuador de cada GeoTIFF diario mediante rangos HTTP.

Subcomandos:
  descargar  descarga reanudable de los recortes diarios de Ecuador
  procesar   genera recortes anuales, tablas diaria y semanal y el control
  cargar     carga en /raw/chirps y relee cada archivo desde HDFS
"""

import argparse
import hashlib
import http.client
import json
import math
import re
import struct
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from importlib.metadata import version
from pathlib import Path

import imagecodecs
import numpy as np
from filelock import FileLock, Timeout as BloqueoOcupado

from ingesta.comun import hdfs
from ingesta.comun.archivos import (ahora, decimal, escribir_bytes, escribir_csv, guardar_json,
                                    guardar_npz, huella, leer_json, sha256)
from ingesta.comun.malla import Malla, cargar_provincias, fijar_pesos, leer_pesos, pesos_area
from ingesta.comun.semanas import agregar, dias, ultima_semana_completa


RAIZ = Path(__file__).resolve().parents[2]
BASE = "https://data.chc.ucsb.edu/products/CHIRPS/v3.0/daily/final/rnl"
DOCUMENTACION = "https://data.chc.ucsb.edu/products/CHIRPS/v3.0/daily/final/readme.txt"
PATRON_ARCHIVO = re.compile(r"chirps-v3\.0\.rnl\.(\d{4})\.(\d{2})\.(\d{2})\.tif")
INICIO = date(2019, 12, 1)  # domingo de 2019-SE49: permite rezagos de 1 a 4 semanas en 2020-SE1
MALLA = Malla(oeste=-180.0, norte=60.0, paso=0.05, columnas=7200, filas=2400)
SIN_DATO = -9999.0
MAXIMO_DIARIO = 2000.0
AGENTE = "hidrovigia-academico/1.0 (uso no comercial)"
PAUSA = 3.0
PAUSA_MAXIMA = 8.0
MAX_FRANJAS = 8 * 1024 * 1024
COLA = 32768
# Margen alrededor de las franjas previstas a partir del día anterior: su posición cambia hasta
# unos 1,9 MB de un día a otro (percentil 95: 0,85 MB). Si no alcanza, se piden aparte.
MARGEN = 1024 * 1024
# Algunos GeoTIFF de UCSB (p. ej. 2025-08-14, fila 1288) tienen un flujo LZW que sigue unos bytes
# después de completar la fila; libtiff los ignora porque deja de leer al llenar la fila. Se aceptan
# hasta este exceso, se descartan y se registran; una fila más corta siempre es un error.
EXCESO_MAXIMO = 256
# Más días ausentes que esto en los listados indica un listado incompleto, no huecos del producto.
MAX_FALTANTES = 31
# Etiquetas TIFF obligatorias y su valor esperado.
TIFF_ESPERADO = {256: 7200, 257: 2400, 258: 32, 259: 5, 277: 1, 278: 1, 339: 3}
ESCALA = (0.05, 0.05, 0.0)
PUNTO_ENLACE = (0.0, 0.0, 0.0, -180.0, 60.0, 0.0)
TIPOS = {1: ("B", 1), 2: ("s", 1), 3: ("H", 2), 4: ("I", 4), 11: ("f", 4), 12: ("d", 8), 16: ("Q", 8)}


class ArchivoCambiado(Exception):
    """El servidor dejó de servir la misma versión del archivo entre dos rangos."""


class RangosNoAdmitidos(Exception):
    """El servidor no respondió con todos los rangos pedidos en una sola petición."""


def nombre_archivo(fecha):
    return f"chirps-v3.0.rnl.{fecha.year}.{fecha.month:02}.{fecha.day:02}.tif"


def url_dia(fecha):
    return f"{BASE}/{fecha.year}/{nombre_archivo(fecha)}"


class Cliente:
    """Peticiones HTTP espaciadas, con rangos, reintentos y control de versión por ETag."""

    def __init__(self, abrir=urllib.request.urlopen, dormir=time.sleep, pausa=PAUSA,
                 reloj=time.monotonic):
        self.abrir, self.dormir, self.pausa, self.reloj = abrir, dormir, pausa, reloj
        self.pausa_base = pausa
        self.ultima = None
        self.peticiones = 0
        self.exitos = 0
        self.multirango = True

    def obtener(self, url, rango=None, etag=None):
        cabeceras = {"User-Agent": AGENTE}
        if rango:
            cabeceras["Range"] = "bytes=" + (rango if isinstance(rango, str) else f"{rango[0]}-{rango[1]}")
        if etag:
            cabeceras["If-Range"] = etag
        for intento in range(10):
            if self.ultima is not None:
                restante = self.pausa - (self.reloj() - self.ultima)
                if restante > 0:
                    self.dormir(restante)
            self.ultima = self.reloj()
            self.peticiones += 1
            try:
                with self.abrir(urllib.request.Request(url, headers=cabeceras), timeout=120) as r:
                    estado = getattr(r, "status", 200)
                    encabezados = {k.lower(): v for k, v in r.headers.items()}
                    if rango and estado != 206:
                        raise ArchivoCambiado(f"Se esperaba un rango (206) y llegó {estado}: {url}")
                    contenido = r.read()
                # Tras una racha sin rechazos, la pausa vuelve a acercarse a la inicial.
                self.exitos += 1
                if self.exitos >= 60 and self.pausa > self.pausa_base:
                    self.pausa = max(self.pausa_base, self.pausa - 0.25)
                    self.exitos = 0
                return estado, encabezados, contenido
            except urllib.error.HTTPError as error:
                if error.code == 429 and intento < 9:
                    # El servidor limita la frecuencia: se espacian las peticiones siguientes.
                    self.pausa = min(self.pausa + 0.5, PAUSA_MAXIMA)
                    self.exitos = 0
                    espera = error.headers.get("Retry-After") if error.headers else None
                    espera = int(espera) if espera and espera.isdigit() else 10 * (intento + 1)
                    print(f"UCSB pidió esperar (429): pausa de {espera} s; "
                          f"{self.pausa:.1f} s entre peticiones", flush=True)
                    self.dormir(espera)
                    continue
                if error.code >= 500 and intento < 5:
                    self.dormir(15 * 2 ** intento)
                    continue
                raise ValueError(f"UCSB devolvió HTTP {error.code}: {url}") from error
            except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.HTTPException) as error:
                if intento < 5:
                    self.dormir(15 * 2 ** intento)
                    continue
                raise ValueError(f"Sin respuesta de UCSB: {url}: {error!r}") from error
        raise ValueError(f"Demasiados reintentos: {url}")

    def rango(self, url, inicio, fin, etag=None):
        _, cabeceras, cuerpo = self.obtener(url, (inicio, fin), etag)
        coincide = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", cabeceras.get("content-range", ""))
        if (not coincide or int(coincide[1]) != inicio or int(coincide[2]) != fin
                or len(cuerpo) != fin - inicio + 1):
            raise ValueError(f"Rango incompleto o inesperado en {url}")
        if etag and cabeceras.get("etag") != etag:
            raise ArchivoCambiado(f"El archivo cambió durante la lectura: {url}")
        return cabeceras, cuerpo, int(coincide[3])

    def sufijo(self, url, longitud):
        """Últimos `longitud` bytes del archivo (rango de sufijo); devuelve también el tamaño total."""
        _, cabeceras, cuerpo = self.obtener(url, ("", longitud))
        coincide = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", cabeceras.get("content-range", ""))
        if not coincide:
            raise ValueError(f"Rango final inesperado en {url}")
        a, b, total = int(coincide[1]), int(coincide[2]), int(coincide[3])
        if b != total - 1 or len(cuerpo) != b - a + 1 or len(cuerpo) != min(longitud, total):
            raise ValueError(f"Rango final incompleto en {url}")
        return cabeceras, cuerpo, total


    def rangos(self, url, pedidos):
        """Varios rangos en una petición (multipart/byteranges).

        `pedidos` son pares (inicio, fin) o ("", n) para los últimos n bytes. Devuelve las
        cabeceras, {(inicio, fin): bytes} y el tamaño total; RangosNoAdmitidos si falta alguno.
        """
        especificacion = ",".join(f"{a}-{b}" for a, b in pedidos)
        try:
            _, cabeceras, cuerpo = self.obtener(url, especificacion)
        except ArchivoCambiado as error:
            raise RangosNoAdmitidos(str(error)) from error
        tipo = cabeceras.get("content-type", "")
        if tipo.lower().startswith("multipart/byteranges"):
            partes = partes_multirango(cuerpo, tipo)
        else:
            coincide = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", cabeceras.get("content-range", ""))
            if not coincide:
                raise RangosNoAdmitidos(f"Respuesta sin rangos reconocibles: {url}")
            partes = [(int(coincide[1]), int(coincide[2]), int(coincide[3]), cuerpo)]
        totales = {total for _, _, total, _ in partes}
        if len(totales) != 1:
            raise ValueError(f"Rangos de archivos de distinto tamaño en {url}")
        total = totales.pop()
        bloques = {}
        for a, b, _, datos in partes:
            if len(datos) != b - a + 1 or b >= total:
                raise ValueError(f"Rango incompleto o inesperado en {url}")
            bloques[(a, b)] = datos
        for a, b in pedidos:
            a, b = (max(0, total - b), total - 1) if a == "" else (a, min(b, total - 1))
            if not any(x <= a and b <= y for x, y in bloques):
                raise RangosNoAdmitidos(f"El servidor no devolvió el rango {a}-{b}: {url}")
        return cabeceras, bloques, total


def partes_multirango(cuerpo, tipo):
    """Separa una respuesta multipart/byteranges en (inicio, fin, total, bytes), por longitud declarada."""
    coincide = re.search(r'boundary="?([^";]+)"?', tipo)
    if not coincide:
        raise ValueError("Respuesta multipart sin separador")
    separador = b"--" + coincide[1].strip().encode("latin-1")
    partes = []
    posicion = cuerpo.find(separador)
    while posicion >= 0:
        posicion += len(separador)
        if cuerpo[posicion:posicion + 2] == b"--":
            break
        fin_cabecera = cuerpo.find(b"\r\n\r\n", posicion)
        if fin_cabecera < 0:
            raise ValueError("Parte multipart sin cabecera completa")
        cabecera = cuerpo[posicion:fin_cabecera].decode("latin-1")
        rango = re.search(r"(?im)^content-range:\s*bytes (\d+)-(\d+)/(\d+)\s*$", cabecera)
        if not rango:
            raise ValueError("Parte multipart sin Content-Range")
        a, b, total = map(int, rango.groups())
        inicio = fin_cabecera + 4
        datos = cuerpo[inicio:inicio + b - a + 1]
        if len(datos) != b - a + 1:
            raise ValueError("Parte multipart incompleta")
        partes.append((a, b, total, datos))
        posicion = cuerpo.find(separador, inicio + len(datos))
    if not partes:
        raise ValueError("Respuesta multipart vacía")
    return partes


def buscar_ifd(cola):
    """Posiciones de la cola que contienen un directorio TIFF completo que empieza por ImageWidth=7200."""
    patron = struct.pack("<HHIHH", 256, 3, 1, 7200, 0)
    candidatos = []
    posicion = cola.find(patron)
    while posicion >= 0:
        inicio = posicion - 2
        if inicio >= 0:
            (entradas,) = struct.unpack("<H", cola[inicio:inicio + 2])
            final = inicio + 2 + 12 * entradas
            if 8 <= entradas <= 64 and final + 4 <= len(cola):
                etiquetas = [struct.unpack("<H", cola[inicio + 2 + 12 * i:inicio + 4 + 12 * i])[0]
                             for i in range(entradas)]
                if etiquetas == sorted(set(etiquetas)) and cola[final:final + 4] == b"\0\0\0\0":
                    candidatos.append(inicio)
        posicion = cola.find(patron, posicion + 1)
    return candidatos


def leer_ifd(leer, desplazamiento, total):
    """Interpreta el primer directorio de un TIFF clásico little-endian."""
    if not 8 <= desplazamiento < total - 2:
        raise ValueError("Desplazamiento del directorio TIFF fuera del archivo")
    (entradas,) = struct.unpack("<H", leer(desplazamiento, 2))
    bloque = leer(desplazamiento + 2, 12 * entradas)
    etiquetas = {}
    for i in range(entradas):
        etiqueta, tipo, cuenta, valor = struct.unpack("<HHI4s", bloque[12 * i:12 * i + 12])
        if tipo not in TIPOS:
            continue
        formato, tamano = TIPOS[tipo]
        longitud = tamano * cuenta
        datos = valor[:longitud] if longitud <= 4 else leer(struct.unpack("<I", valor)[0], longitud)
        if tipo == 2:
            etiquetas[etiqueta] = datos.rstrip(b"\0").decode("latin-1")
        else:
            etiquetas[etiqueta] = struct.unpack("<" + formato * cuenta, datos)
    return etiquetas


def validar_etiquetas(etiquetas):
    for etiqueta, esperado in TIFF_ESPERADO.items():
        if etiquetas.get(etiqueta) != (esperado,):
            raise ValueError(f"Etiqueta TIFF {etiqueta} inesperada: {etiquetas.get(etiqueta)}")
    if etiquetas.get(284, (1,)) != (1,) or etiquetas.get(317, (1,)) != (1,):
        raise ValueError("Configuración planar o predictor TIFF no admitidos")
    escala = etiquetas.get(33550)
    enlace = etiquetas.get(33922)
    if (not escala or len(escala) != 3 or any(abs(a - b) > 1e-6 for a, b in zip(escala, ESCALA))
            or enlace != PUNTO_ENLACE):
        raise ValueError(f"Georreferencia distinta de la malla CHIRPS 0,05°: {escala} {enlace}")
    if len(etiquetas.get(273, ())) != 2400 or len(etiquetas.get(279, ())) != 2400:
        raise ValueError("Se esperaba una franja por fila")


def descargar_dia(cliente, fecha, ventanas, previsto=None):
    """Lee directorio y franjas de las filas de Ecuador; devuelve recortes y procedencia.

    Los GeoTIFF de UCSB guardan el directorio y sus tablas al final. Con `previsto` (el rango
    de franjas de otro día) se piden en una sola petición la cola y ese rango con margen; si
    las franjas reales quedan fuera, se piden aparte. Sin previsión, o si el servidor no
    admite varios rangos, se lee primero la cola y después las franjas.
    """
    url = url_dia(fecha)
    bloques, lectura = {}, "cola+franjas"
    if previsto and cliente.multirango:
        pedido = (max(0, previsto[0] - MARGEN), previsto[1] + MARGEN)
        try:
            cabeceras, bloques, total = cliente.rangos(url, [pedido, ("", COLA)])
            lectura = "multirango"
        except RangosNoAdmitidos as aviso:
            print(f"UCSB no admite varios rangos ({aviso}); se usan dos peticiones por día", flush=True)
            cliente.multirango = False
    if not bloques:
        cabeceras, cola, total = cliente.sufijo(url, COLA)
        bloques = {(total - len(cola), total - 1): cola}
    etag = cabeceras.get("etag")
    if not etag:
        raise ValueError(f"El servidor no informó ETag: {url}")
    inicio_cola = max(0, total - COLA)
    cola = next(cuerpo[inicio_cola - x:] for (x, y), cuerpo in bloques.items()
                if x <= inicio_cola and y == total - 1)
    resumen_meta = hashlib.sha256(cola)
    candidatos = buscar_ifd(cola)
    if len(candidatos) == 1:
        desplazamiento, localizacion = total - len(cola) + candidatos[0], "cola"
    else:
        _, inicio, _ = cliente.rango(url, 0, 7, etag)
        resumen_meta.update(inicio)
        if inicio[:4] != b"II*\x00":
            raise ValueError(f"No es un TIFF clásico little-endian: {url}")
        (desplazamiento,) = struct.unpack("<I", inicio[4:8])
        localizacion = "cabecera"

    def leer(posicion, longitud):
        for (a, b), cuerpo in bloques.items():
            if a <= posicion and posicion + longitud - 1 <= b:
                return cuerpo[posicion - a:posicion - a + longitud]
        a, b = posicion, min(total - 1, max(posicion + longitud - 1, posicion + 32767))
        _, cuerpo, _ = cliente.rango(url, a, b, etag)
        bloques[(a, b)] = cuerpo
        resumen_meta.update(cuerpo)
        return cuerpo[:longitud]

    etiquetas = leer_ifd(leer, desplazamiento, total)
    validar_etiquetas(etiquetas)
    fila0 = min(v["fila0"] for v in ventanas.values())
    fila1 = max(v["fila1"] for v in ventanas.values())
    desplazamientos, cuentas = etiquetas[273], etiquetas[279]
    a = min(desplazamientos[f] for f in range(fila0, fila1 + 1))
    b = max(desplazamientos[f] + cuentas[f] for f in range(fila0, fila1 + 1)) - 1
    if b < a or b - a + 1 > MAX_FRANJAS or b >= total:
        raise ValueError(f"Las franjas de Ecuador no forman un bloque legible: {url}")
    franjas = next((cuerpo[a - x:b - x + 1] for (x, y), cuerpo in bloques.items() if x <= a and b <= y), None)
    if franjas is None:
        _, franjas, _ = cliente.rango(url, a, b, etag)
        if lectura == "multirango":
            lectura = "multirango+franjas"
    filas, excesos = {}, {}
    for f in range(fila0, fila1 + 1):
        crudo = franjas[desplazamientos[f] - a:desplazamientos[f] - a + cuentas[f]]
        datos = imagecodecs.lzw_decode(crudo)
        if not 7200 * 4 <= len(datos) <= 7200 * 4 + EXCESO_MAXIMO:
            raise ValueError(f"La fila {f} no se decodificó completa ({len(datos)} bytes): {url}")
        if len(datos) > 7200 * 4:
            excesos[str(f)] = len(datos) - 7200 * 4
        filas[f] = np.frombuffer(datos[:7200 * 4], dtype="<f4")
    recortes = {}
    for zona, v in ventanas.items():
        recorte = np.stack([filas[f][v["col0"]:v["col1"] + 1] for f in range(v["fila0"], v["fila1"] + 1)])
        validar_valores(recorte, f"{fecha} {zona}")
        recortes[zona] = recorte.astype(np.float32)
    meta = {"fecha": fecha.isoformat(), "url": url, "etag": etag,
            "last_modified": cabeceras.get("last-modified", ""), "bytes_archivo": total,
            "ifd": desplazamiento, "ifd_localizado_en": localizacion, "rango_franjas": [a, b],
            "lectura": lectura, "filas_con_exceso": excesos,
            "sha256_metadatos": resumen_meta.hexdigest(),
            "sha256_franjas": hashlib.sha256(franjas).hexdigest(), "descargado_utc": ahora()}
    return recortes, meta


def validar_valores(arreglo, contexto):
    valido = arreglo != SIN_DATO
    if not np.all(np.isfinite(arreglo)):
        raise ValueError(f"Valores no finitos en {contexto}")
    fuera = valido & ((arreglo < 0) | (arreglo > MAXIMO_DIARIO))
    if fuera.any():
        raise ValueError(f"Lluvia fuera de rango en {contexto}: {arreglo[fuera][:5]}")


def fechas_listadas(html, anio):
    fechas = set()
    for y, m, d in PATRON_ARCHIVO.findall(html.decode("utf-8", errors="replace")):
        fecha = date(int(y), int(m), int(d))
        if fecha.year != anio:
            raise ValueError(f"El listado de {anio} contiene {fecha}")
        fechas.add(fecha)
    return fechas


def ventanas_de(pesos):
    ventanas = {}
    for zona in sorted({f["zona"] for f in pesos}):
        filas = [f for f in pesos if f["zona"] == zona]
        ventanas[zona] = {"fila0": min(f["fila"] for f in filas), "fila1": max(f["fila"] for f in filas),
                          "col0": min(f["columna"] for f in filas), "col1": max(f["columna"] for f in filas)}
    return ventanas


def preparar_pesos(directorio, esperado=None):
    provincias = cargar_provincias(RAIZ / "data/geo/limites_provincias.geojson",
                                   RAIZ / "data/geo/catalogo_provincias.csv")
    return fijar_pesos(directorio / "pesos_pixeles.csv", pesos_area(provincias, MALLA), esperado)


def fijar_ventanas_cache(directorio, ventanas, registradas):
    """La caché guarda las ventanas con que se recortó y no se reutiliza con otras."""
    ruta = directorio / "cache" / "ventanas.json"
    if ruta.exists():
        if leer_json(ruta) != ventanas:
            raise ValueError("La caché se recortó con otras ventanas; use otro directorio")
        return
    if any((directorio / "cache").glob("*/*.npz")) and registradas != ventanas:
        raise ValueError("Hay recortes en caché sin ventanas registradas; use otro directorio")
    guardar_json(ruta, ventanas)


def ruta_cache(directorio, fecha):
    return directorio / "cache" / str(fecha.year) / f"{fecha.isoformat()}.npz"


def leer_cache(directorio, fecha, ventanas):
    ruta = ruta_cache(directorio, fecha)
    if not ruta.is_file() or ruta.is_symlink():
        return None
    try:
        with np.load(ruta, allow_pickle=False) as datos:
            meta = json.loads(str(datos["metadatos"]))
            recortes = {z: datos[z] for z in ventanas}
    except (OSError, ValueError, KeyError, json.JSONDecodeError):
        return None
    for zona, v in ventanas.items():
        if recortes[zona].shape != (v["fila1"] - v["fila0"] + 1, v["col1"] - v["col0"] + 1):
            return None
    if meta.get("fecha") != fecha.isoformat():
        return None
    return recortes, meta


def _listados(directorio, cliente, anios):
    disponibles = set()
    for anio in anios:
        _, _, html = cliente.obtener(f"{BASE}/{anio}/")
        escribir_bytes(directorio / "listados" / f"rnl_{anio}.html", html)
        disponibles |= fechas_listadas(html, anio)
    return disponibles


def _descargar(directorio, fin=None, cliente=None, hoy=None):
    cliente = cliente or Cliente()
    ruta_estado = directorio / "estado.json"
    estado = leer_json(ruta_estado) if ruta_estado.exists() else None
    pesos, huella_pesos = preparar_pesos(directorio, estado["parametros"]["pesos_sha256"] if estado else None)
    ventanas = ventanas_de(pesos)
    if estado:
        # El corte y los días sin archivo se fijan en la primera ejecución: reanudar no los cambia.
        parametros = estado["parametros"]
        if parametros["ventanas"] != ventanas:
            raise ValueError("Las ventanas cambiaron respecto de la descarga en curso")
        if fin and fin.isoformat() != parametros["fin"]:
            raise ValueError(f"La descarga en curso usa el corte {parametros['fin']}; "
                             "use otro directorio para un corte distinto")
        fijar_ventanas_cache(directorio, ventanas, parametros["ventanas"])
        fin = date.fromisoformat(parametros["fin"])
        periodo = dias(INICIO, fin)
        faltantes = {date.fromisoformat(d) for d in estado["faltantes"]}
    else:
        fijar_ventanas_cache(directorio, ventanas, None)
        anio_final = fin.year if fin else (hoy or datetime.now(timezone.utc).date()).year
        disponibles = _listados(directorio, cliente, range(INICIO.year, anio_final + 1))
        if fin is None:
            if not disponibles:
                raise ValueError("Los listados de UCSB no contienen archivos diarios")
            fin = max(disponibles)
        periodo = dias(INICIO, fin)
        faltantes = {d for d in periodo if d not in disponibles}
        if len(faltantes) > MAX_FALTANTES:
            raise ValueError(f"{len(faltantes)} días del periodo no figuran en los listados de UCSB; "
                             "revisar los listados antes de fijar el corte")
        parametros = {"base": BASE, "producto": "CHIRPS v3.0 final, desagregación diaria rnl (ERA5)",
                      "inicio": INICIO.isoformat(), "fin": fin.isoformat(), "ventanas": ventanas,
                      "pesos_sha256": huella_pesos, "fijado_utc": ahora()}
        estado = {"parametros": parametros, "faltantes": sorted(d.isoformat() for d in faltantes)}
        guardar_json(ruta_estado, estado)
    pendientes = [d for d in periodo if d not in faltantes and leer_cache(directorio, d, ventanas) is None]
    print(f"CHIRPS v3 rnl: {len(periodo)} días {INICIO}..{fin}; {len(faltantes)} sin archivo; "
          f"{len(pendientes)} pendientes", flush=True)
    inicio_reloj = time.monotonic()
    previsto = None
    if pendientes:
        anterior = leer_cache(directorio, pendientes[0] - timedelta(days=1), ventanas)
        previsto = anterior[1]["rango_franjas"] if anterior else None
    for n, fecha in enumerate(pendientes, 1):
        recortes, meta = descargar_dia(cliente, fecha, ventanas, previsto)
        previsto = meta["rango_franjas"]
        guardar_npz(ruta_cache(directorio, fecha), metadatos=np.array(json.dumps(meta)), **recortes)
        if n % 50 == 0 or n == len(pendientes):
            minutos = (time.monotonic() - inicio_reloj) / 60
            print(f"{n}/{len(pendientes)} días descargados ({fecha}); {minutos:.1f} min; "
                  f"{cliente.peticiones} peticiones", flush=True)
    print("Descarga completa", flush=True)
    return estado


def promedios(pesos, ventanas, cubos):
    """Media diaria ponderada por área y fracción del área con dato, por provincia."""
    salida = {}
    por_provincia = defaultdict(list)
    for fila in pesos:
        por_provincia[fila["provincia_cod"]].append(fila)
    for cod, filas in por_provincia.items():
        zona = filas[0]["zona"]
        v = ventanas[zona]
        f = np.array([x["fila"] - v["fila0"] for x in filas])
        c = np.array([x["columna"] - v["col0"] for x in filas])
        w = np.array([x["area_km2"] for x in filas])
        valores = cubos[zona][:, f, c].astype(np.float64)
        valido = valores != SIN_DATO
        con_dato = (valido * w).sum(axis=1)
        suma = np.where(valido, valores, 0.0) @ w
        with np.errstate(invalid="ignore", divide="ignore"):
            media = np.where(con_dato > 0, suma / con_dato, np.nan)
        salida[cod] = (media, con_dato / w.sum())
    return salida


def _procesar(directorio):
    estado = leer_json(directorio / "estado.json")
    parametros = estado["parametros"]
    ruta_pesos = directorio / "pesos_pixeles.csv"
    if sha256(ruta_pesos) != parametros["pesos_sha256"]:
        raise ValueError("pesos_pixeles.csv no corresponde a la descarga registrada")
    pesos = leer_pesos(ruta_pesos)
    ventanas = parametros["ventanas"]
    ruta_ventanas = directorio / "cache" / "ventanas.json"
    if not ruta_ventanas.is_file() or leer_json(ruta_ventanas) != ventanas:
        raise ValueError("La caché no registra las ventanas de la descarga: completar la descarga")
    inicio, fin = date.fromisoformat(parametros["inicio"]), date.fromisoformat(parametros["fin"])
    faltantes = set(estado["faltantes"])
    periodo = dias(inicio, fin)
    con_archivo = [d for d in periodo if d.isoformat() not in faltantes]
    if not con_archivo:
        raise ValueError("No hay días descargados en el periodo")
    for fecha in sorted(faltantes):
        if ruta_cache(directorio, date.fromisoformat(fecha)).exists():
            raise ValueError(f"{fecha} figura sin archivo pero tiene recorte en caché; revisar estado.json")
    cubos = {z: [] for z in ventanas}
    descargas, excesos = [], {}
    for fecha in periodo:
        if fecha.isoformat() in faltantes:
            descargas.append({"fecha": fecha.isoformat(), "estado": "sin_archivo"})
            continue
        leido = leer_cache(directorio, fecha, ventanas)
        if leido is None:
            raise ValueError(f"Falta el recorte de {fecha}: completar la descarga")
        recortes, meta = leido
        if meta.get("filas_con_exceso"):
            excesos[fecha.isoformat()] = meta["filas_con_exceso"]
        for zona in ventanas:
            validar_valores(recortes[zona], f"{fecha} {zona}")
            cubos[zona].append(recortes[zona])
        descargas.append({"estado": "descargado", **{k: meta[k] for k in (
            "fecha", "url", "etag", "last_modified", "bytes_archivo", "sha256_metadatos",
            "sha256_franjas", "descargado_utc")}, "rango_franjas": f"{meta['rango_franjas'][0]}-{meta['rango_franjas'][1]}"})
    cubos = {z: np.stack(a) if a else np.empty((0, 0, 0), np.float32) for z, a in cubos.items()}
    archivos = ["pesos_pixeles.csv", *sorted(f"listados/{p.name}" for p in (directorio / "listados").glob("rnl_*.html"))]
    for anio in sorted({d.year for d in con_archivo}):
        indices = [i for i, d in enumerate(con_archivo) if d.year == anio]
        ruta = f"recortes/chirps_v3_rnl_{anio}.npz"
        guardar_npz(directorio / ruta,
                    fechas=np.array([con_archivo[i].isoformat() for i in indices]),
                    **{z: cubos[z][indices] for z in ventanas},
                    **{f"ventana_{z}": np.array([v["fila0"], v["fila1"], v["col0"], v["col1"]])
                       for z, v in ventanas.items()})
        archivos.append(ruta)
    escribir_csv(directorio / "descargas.csv",
                 ["fecha", "estado", "url", "etag", "last_modified", "bytes_archivo", "rango_franjas",
                  "sha256_metadatos", "sha256_franjas", "descargado_utc"], descargas)
    medias = promedios(pesos, ventanas, cubos)
    nombres = {f["provincia_cod"]: f["provincia"] for f in pesos}
    posicion = {d: i for i, d in enumerate(con_archivo)}
    diarios, filas_diarias, fraccion_minima = {}, [], {}
    for cod in sorted(medias):
        media, fraccion = medias[cod]
        diarios[cod] = {}
        fraccion_minima[cod] = round(float(fraccion.min()), 6) if len(fraccion) else None
        for fecha in periodo:
            i = posicion.get(fecha)
            if i is None:
                valor, parte, marca = None, None, "sin_archivo"
            elif math.isnan(media[i]):
                valor, parte, marca = None, 0.0, "sin_pixeles_validos"
            else:
                valor, parte, marca = float(media[i]), float(fraccion[i]), "ok"
            diarios[cod][fecha] = {"lluvia_mm": valor}
            filas_diarias.append({"provincia_cod": cod, "provincia": nombres[cod], "fecha": fecha.isoformat(),
                                  "lluvia_mm": decimal(valor), "fraccion_area": decimal(parte, 4),
                                  "estado": marca})
    escribir_csv(directorio / "lluvia_diaria.csv",
                 ["provincia_cod", "provincia", "fecha", "lluvia_mm", "fraccion_area", "estado"], filas_diarias)
    semanales = agregar(diarios, {"lluvia_mm": "suma"}, inicio, fin)
    escribir_csv(directorio / "lluvia_semanal.csv",
                 ["provincia_cod", "provincia", "anio", "semana_epi", "fecha_inicio", "fecha_fin",
                  "dias_con_dato", "estado", "lluvia_mm"],
                 [{**f, "provincia": nombres[f["provincia_cod"]], "lluvia_mm": decimal(f["lluvia_mm"])}
                  for f in semanales])
    archivos += ["descargas.csv", "lluvia_diaria.csv", "lluvia_semanal.csv"]
    anio, semana = ultima_semana_completa(fin)
    control = {
        "generado_utc": ahora(),
        "fuente": {"nombre": "CHIRPS v3.0 final, diario, desagregación rnl (ERA5)", "base": BASE,
                   "documentacion": DOCUMENTACION,
                   "referencia": "Funk et al. (2026), Scientific Data 13, 718, doi:10.1038/s41597-026-07096-4",
                   "licencia": "Dominio público (Climate Hazards Center, UCSB)",
                   "unidad": "mm/día", "sin_dato": SIN_DATO,
                   "dia": "día civil UTC de la desagregación diaria",
                   "lectura": "rangos HTTP de las filas de Ecuador de cada GeoTIFF diario"},
        "periodo": {"inicio": inicio.isoformat(), "fin": fin.isoformat(),
                    "ultima_semana_completa": {"anio": anio, "semana_epi": semana}},
        "descarga": {"corte_fijado_utc": parametros.get("fijado_utc"),
                     "primer_dia_descargado_utc": min((d["descargado_utc"] for d in descargas
                                                       if d["estado"] == "descargado"), default=None),
                     "ultimo_dia_descargado_utc": max((d["descargado_utc"] for d in descargas
                                                       if d["estado"] == "descargado"), default=None)},
        "malla": {"paso_grados": MALLA.paso, "origen": [MALLA.oeste, MALLA.norte], "ventanas": ventanas,
                  "pixeles": len({(f["fila"], f["columna"]) for f in pesos}), "filas_pesos": len(pesos),
                  "ponderacion": "área geodésica WGS84 de la intersección píxel-provincia; "
                                 "se excluyen píxeles sin dato"},
        "controles": {"dias": len(periodo), "dias_descargados": len(con_archivo),
                      "dias_sin_archivo": sorted(faltantes),
                      "fraccion_area_minima": fraccion_minima,
                      "filas_con_bytes_de_mas": excesos,
                      "filas_diarias": len(filas_diarias),
                      "semanas_completas": sum(f["estado"] == "completa" for f in semanales),
                      "semanas_incompletas": sum(f["estado"] == "incompleta" for f in semanales)},
        "dependencias": {p: version(p) for p in ("numpy", "imagecodecs", "shapely", "pyproj", "epiweeks", "filelock")},
        "archivos": {ruta: huella(directorio / ruta) for ruta in archivos},
    }
    guardar_json(directorio / "control.json", control)
    print(f"CHIRPS procesado: {len(con_archivo)} días, {len(filas_diarias)} filas diarias; "
          f"última semana completa {anio}-SE{semana:02}", flush=True)
    return control


def validar_control(directorio):
    control = leer_json(directorio / "control.json")
    for ruta, esperada in control["archivos"].items():
        if huella(directorio / ruta) != esperada:
            raise ValueError(f"{ruta} cambió después de procesar; repetir el procesamiento")
    return control


def _cargar(directorio):
    control = validar_control(directorio)
    return hdfs.cargar(directorio, [*control["archivos"], "control.json"], "control.json", "/raw/chirps")


def ejecutar(accion, directorio, **opciones):
    directorio = Path(directorio).resolve()
    directorio.mkdir(parents=True, exist_ok=True)
    with FileLock(directorio / ".descarga.lock", timeout=0):
        return {"descargar": _descargar, "procesar": _procesar, "cargar": _cargar}[accion](
            directorio, **opciones)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("accion", choices=["descargar", "procesar", "cargar"])
    parser.add_argument("--directorio", type=Path, default=RAIZ / "data/chirps")
    parser.add_argument("--fin", type=date.fromisoformat,
                        help="Último día a descargar (AAAA-MM-DD); por defecto, el último publicado")
    parser.add_argument("--pausa", type=float, default=PAUSA, help="Segundos entre peticiones a UCSB")
    args = parser.parse_args(argv)
    if args.accion != "descargar" and (args.fin or args.pausa != PAUSA):
        parser.error("--fin y --pausa solo se usan con descargar")
    opciones = {"fin": args.fin, "cliente": Cliente(pausa=args.pausa)} if args.accion == "descargar" else {}
    try:
        ejecutar(args.accion, args.directorio, **opciones)
    except (OSError, ValueError, KeyError, json.JSONDecodeError, ArchivoCambiado, BloqueoOcupado) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
