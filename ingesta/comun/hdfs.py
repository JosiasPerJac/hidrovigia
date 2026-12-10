"""Carga un conjunto cerrado de archivos en HDFS y lo verifica al releerlo."""

import io
import json
import re
import subprocess
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

from ingesta.comun.archivos import ahora, guardar_json, huella


RAIZ = Path(__file__).resolve().parents[2]
NAMENODE = "hdfs://namenode:9000"
PATRON_RUTA = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*(/[A-Za-z0-9_][A-Za-z0-9_.-]*)*")
PATRON_DESTINO = re.compile(r"/raw/[a-z0-9_-]+")
MANIFIESTO = "manifiesto.json"

# Programa autocontenido que corre dentro del contenedor namenode.
RECEPTOR = r'''
import hashlib, json, re, subprocess, sys, tarfile, tempfile
from pathlib import Path, PurePosixPath
from datetime import datetime, timezone

PATRON = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*(/[A-Za-z0-9_][A-Za-z0-9_.-]*)*")


def huella(ruta):
    resumen = hashlib.sha256()
    longitud = 0
    with open(ruta, "rb") as entrada:
        while bloque := entrada.read(1024 * 1024):
            resumen.update(bloque)
            longitud += len(bloque)
    return {"bytes": longitud, "sha256": resumen.hexdigest()}


def principal(destino, retirar=None):
    if retirar is not None and not PATRON.fullmatch(retirar):
        raise ValueError("Ruta a retirar inválida: " + repr(retirar))
    with tempfile.TemporaryDirectory(prefix="hidrovigia-carga-") as temporal:
        raiz = Path(temporal)
        datos = raiz / "datos"
        datos.mkdir()
        esperados = None
        recibidos = set()
        with tarfile.open(fileobj=sys.stdin.buffer, mode="r|") as paquete:
            for miembro in paquete:
                if esperados is None:
                    if miembro.name != "manifiesto.json" or not miembro.isfile():
                        raise ValueError("El paquete debe empezar por el manifiesto")
                    manifiesto = json.load(paquete.extractfile(miembro))
                    esperados = {}
                    for fila in manifiesto:
                        if not PATRON.fullmatch(fila["ruta"]) or fila["ruta"] in esperados:
                            raise ValueError("Ruta inválida o repetida: " + repr(fila["ruta"]))
                        esperados[fila["ruta"]] = fila
                    continue
                fila = esperados.get(miembro.name)
                if (fila is None or not miembro.isfile() or miembro.name in recibidos
                        or miembro.size != fila["bytes"]):
                    raise ValueError("Miembro inesperado: " + repr(miembro.name))
                salida = datos / miembro.name
                salida.parent.mkdir(parents=True, exist_ok=True)
                with paquete.extractfile(miembro) as fuente, salida.open("xb") as escrito:
                    while bloque := fuente.read(1024 * 1024):
                        escrito.write(bloque)
                if huella(salida) != {"bytes": fila["bytes"], "sha256": fila["sha256"]}:
                    raise ValueError("El paquete difiere del manifiesto: " + miembro.name)
                recibidos.add(miembro.name)
        if esperados is None or recibidos != set(esperados):
            raise ValueError("El paquete está incompleto")
        base = ["hdfs", "dfs"]
        subprocess.run(base + ["-mkdir", "-p", destino], check=True, stdout=sys.stderr)
        if retirar:
            # El control anterior deja de acreditar el destino antes de que cambien los datos.
            subprocess.run(base + ["-rm", "-f", destino + "/" + retirar], check=True, stdout=sys.stderr)
        fuentes = [str(p) for p in sorted(datos.iterdir())]
        subprocess.run(base + ["-put", "-f", *fuentes, destino], check=True, stdout=sys.stderr)
        grupos = {}
        for ruta in esperados:
            grupos.setdefault(str(PurePosixPath(ruta).parent), []).append(ruta)
        lecturas = raiz / "lecturas"
        for carpeta, rutas in sorted(grupos.items()):
            copia = lecturas / carpeta
            copia.mkdir(parents=True, exist_ok=True)
            subprocess.run(base + ["-get", "-f", *[destino + "/" + r for r in sorted(rutas)], str(copia)],
                           check=True, stdout=sys.stderr)
            for ruta in rutas:
                archivo = copia / PurePosixPath(ruta).name
                fila = esperados[ruta]
                if not archivo.is_file() or huella(archivo) != {"bytes": fila["bytes"], "sha256": fila["sha256"]}:
                    raise ValueError("La lectura HDFS difiere del archivo local: " + ruta)
        return {"destino": destino, "verificado_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "archivos": manifiesto}


try:
    print(json.dumps(principal(*sys.argv[1:3]), ensure_ascii=False))
except Exception as error:
    print("Error remoto: " + str(error), file=sys.stderr)
    sys.exit(1)
'''


def validar_ruta(ruta):
    if not isinstance(ruta, str) or not PATRON_RUTA.fullmatch(ruta) or ".." in PurePosixPath(ruta).parts:
        raise ValueError(f"Ruta de carga inválida: {ruta!r}")
    return ruta


def manifiesto(directorio, rutas):
    directorio = Path(directorio)
    filas = []
    for ruta in sorted(set(rutas)):
        validar_ruta(ruta)
        actual = directorio
        for parte in PurePosixPath(ruta).parts:
            actual = actual / parte
            if actual.is_symlink():
                raise ValueError(f"Enlace simbólico no admitido: {ruta}")
        if not actual.is_file():
            raise ValueError(f"Archivo ausente: {ruta}")
        filas.append({"ruta": ruta, **huella(actual)})
    if not filas:
        raise ValueError("No hay archivos para cargar")
    return filas


def _paquete(directorio, filas, salida):
    with tarfile.open(fileobj=salida, mode="w") as paquete:
        contenido = json.dumps(filas, ensure_ascii=False).encode("utf-8")
        cabecera = tarfile.TarInfo(MANIFIESTO)
        cabecera.size = len(contenido)
        cabecera.mode = 0o600
        paquete.addfile(cabecera, io.BytesIO(contenido))
        for fila in filas:
            with (Path(directorio) / fila["ruta"]).open("rb") as entrada:
                cabecera = tarfile.TarInfo(fila["ruta"])
                cabecera.size = fila["bytes"]
                cabecera.mode = 0o600
                paquete.addfile(cabecera, entrada)
    salida.flush()
    salida.seek(0)


def subir(directorio, rutas, destino, retirar=None):
    """Envía los archivos en un único paquete; el receptor carga, relee y compara huellas.

    `retirar` es un archivo del destino que se borra antes de sustituir los datos.
    """
    if not PATRON_DESTINO.fullmatch(destino):
        raise ValueError(f"Destino HDFS no admitido: {destino}")
    filas = manifiesto(directorio, rutas)
    uri = NAMENODE + destino
    comando = ["docker", "compose", "exec", "-T", "-e", "HADOOP_USER_NAME=hadoop",
               "-e", "HADOOP_CLIENT_OPTS=-Xmx128m", "namenode", "python3", "-c", RECEPTOR, uri,
               *([validar_ruta(retirar)] if retirar else [])]
    with tempfile.TemporaryFile() as paquete:
        _paquete(directorio, filas, paquete)
        resultado = subprocess.run(comando, cwd=RAIZ, stdin=paquete,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if resultado.returncode:
        detalle = resultado.stderr.decode("utf-8", errors="replace").strip()[-2000:]
        raise ValueError(f"Falló la carga HDFS (código {resultado.returncode}): {detalle}")
    recibo = json.loads(resultado.stdout)
    if recibo.get("destino") != uri or recibo.get("archivos") != filas:
        raise ValueError("El receptor no confirmó el manifiesto completo")
    # Comprueba que los archivos locales no cambiaron durante la carga.
    if manifiesto(directorio, rutas) != filas:
        raise ValueError("Los archivos locales cambiaron durante la carga")
    return recibo


def cargar(directorio, rutas, control, destino):
    """Carga los datos y, solo después, el control que los acredita; guarda el recibo local.

    Antes de sustituir los datos se retiran el control remoto y el recibo local anteriores: si la
    carga falla, ningún control acredita una mezcla de generaciones.
    """
    directorio = Path(directorio)
    manifiesto(directorio, rutas)
    (directorio / "carga_hdfs.json").unlink(missing_ok=True)
    datos = subir(directorio, [r for r in rutas if r != control], destino, retirar=control)
    cierre = subir(directorio, [control], destino)
    recibo = {"destino": NAMENODE + destino, "verificado_utc": ahora(),
              "archivos": datos["archivos"] + cierre["archivos"]}
    guardar_json(directorio / "carga_hdfs.json", recibo)
    print(f"HDFS verificado: {len(recibo['archivos'])} archivos en {NAMENODE + destino}", flush=True)
    return recibo
