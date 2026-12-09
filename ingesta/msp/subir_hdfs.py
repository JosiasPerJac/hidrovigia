"""Carga originales y tablas MSP en HDFS y verifica bytes y SHA-256 al releerlos."""

import argparse
import hashlib
import inspect
import io
import json
import os
import stat
import subprocess
import sys
import tarfile
import tempfile
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from filelock import FileLock, Timeout as BloqueoOcupado
from ingesta.msp.artefactos import validar_artefactos


RAIZ = Path(__file__).resolve().parents[2]
DESTINO = "hdfs://namenode:9000/raw/msp"
ARCHIVOS_RAIZ = {"inventario.json", "inventario.csv", "faltantes.csv"}
EXTENSIONES = {"pdf": {".pdf"}, "paginas": {".html"},
               "ejecuciones": {".json"}, "tablas": {".csv", ".json"}}
NOMBRE_MANIFIESTO = "manifiesto_hdfs.json"


def validar_ruta(ruta):
    """Admite solo rutas relativas canónicas pertenecientes a la lista de datos."""
    if (not isinstance(ruta, str) or any(c in ruta for c in "\\*?[]{}")
            or any(ord(c) < 32 for c in ruta)):
        raise ValueError(f"Ruta de datos inválida: {ruta!r}")
    partes = PurePosixPath(ruta).parts
    if (not partes or str(PurePosixPath(ruta)) != ruta
            or any(p in {".", ".."} or p.startswith(".") for p in partes)):
        raise ValueError(f"Ruta de datos inválida: {ruta!r}")
    if ruta in ARCHIVOS_RAIZ:
        return ruta
    if (len(partes) == 2 and partes[0] in EXTENSIONES
            and PurePosixPath(partes[1]).suffix in EXTENSIONES[partes[0]]):
        return ruta
    raise ValueError(f"Ruta ajena a los datos permitidos: {ruta!r}")


@contextmanager
def abrir_seguro(raiz, ruta):
    """Abre cada componente sin seguir symlinks, incluso si cambia tras listar."""
    validar_ruta(ruta)
    descriptores = []
    try:
        descriptor = os.open(raiz, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        descriptores.append(descriptor)
        partes = PurePosixPath(ruta).parts
        for parte in partes[:-1]:
            descriptor = os.open(parte, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                                 dir_fd=descriptor)
            descriptores.append(descriptor)
        archivo = os.open(partes[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=descriptor)
        with os.fdopen(archivo, "rb") as entrada:
            if not stat.S_ISREG(os.fstat(entrada.fileno()).st_mode):
                raise ValueError(f"No es un archivo regular: {ruta}")
            yield entrada
    finally:
        for descriptor in reversed(descriptores):
            os.close(descriptor)


def huella(entrada):
    resumen = hashlib.sha256()
    longitud = 0
    while bloque := entrada.read(1024 * 1024):
        longitud += len(bloque)
        resumen.update(bloque)
    return {"bytes": longitud, "sha256": resumen.hexdigest()}


def validar_manifiesto(manifiesto):
    rutas = set()
    for fila in manifiesto:
        ruta = validar_ruta(fila["ruta"])
        if ruta in rutas:
            raise ValueError(f"Ruta repetida: {ruta}")
        rutas.add(ruta)
        if (type(fila["bytes"]) is not int or fila["bytes"] < 0
                or not isinstance(fila["sha256"], str) or len(fila["sha256"]) != 64
                or any(c not in "0123456789abcdef" for c in fila["sha256"])):
            raise ValueError(f"Huella inválida: {ruta}")
    requeridas = ARCHIVOS_RAIZ | {"tablas/control.json", "tablas/dengue.csv",
                                 "tablas/leptospirosis.csv", "tablas/documentos.csv"}
    if not requeridas <= rutas:
        raise ValueError(f"Faltan inventarios o control: {sorted(requeridas - rutas)}")
    if not any(r.startswith("pdf/") for r in rutas):
        raise ValueError("No hay PDF para cargar")
    if not any(r.startswith("tablas/") and r.endswith(".csv") for r in rutas):
        raise ValueError("No hay tablas CSV para cargar")


def seleccionar_archivos(directorio):
    """Selecciona archivos directos, sin recorrer carpetas ni enlaces simbólicos."""
    directorio = Path(directorio)
    if directorio.is_symlink() or not directorio.is_dir():
        raise ValueError(f"Directorio de datos inválido: {directorio}")
    archivos = []
    for nombre in sorted(ARCHIVOS_RAIZ):
        archivo = directorio / nombre
        if not archivo.is_symlink() and archivo.is_file():
            archivos.append(nombre)
    for nombre in sorted(EXTENSIONES):
        carpeta = directorio / nombre
        if carpeta.is_symlink() or not carpeta.is_dir():
            continue
        for archivo in sorted(carpeta.iterdir()):
            ruta = f"{nombre}/{archivo.name}"
            if (archivo.name.startswith(".") or archivo.is_symlink()
                    or not archivo.is_file() or archivo.suffix not in EXTENSIONES[nombre]):
                continue
            archivos.append(ruta)
    manifiesto = []
    for ruta in sorted(archivos):
        with abrir_seguro(directorio, ruta) as entrada:
            manifiesto.append({"ruta": ruta, **huella(entrada)})
    validar_manifiesto(manifiesto)
    return manifiesto


def crear_paquete(directorio, manifiesto, salida):
    """Prepara un snapshot sin metadatos personales ni rutas del equipo."""
    validar_manifiesto(manifiesto)
    with tarfile.open(fileobj=salida, mode="w") as paquete:
        contenido = json.dumps(manifiesto, ensure_ascii=False).encode("utf-8")
        cabecera = tarfile.TarInfo(NOMBRE_MANIFIESTO)
        cabecera.size = len(contenido)
        cabecera.mode = 0o600
        paquete.addfile(cabecera, io.BytesIO(contenido))
        for fila in manifiesto:
            with abrir_seguro(directorio, fila["ruta"]) as entrada:
                if os.fstat(entrada.fileno()).st_size != fila["bytes"]:
                    raise ValueError(f"El archivo cambió mientras se preparaba: {fila['ruta']}")
                cabecera = tarfile.TarInfo(fila["ruta"])
                cabecera.size = fila["bytes"]
                cabecera.mode = 0o600
                paquete.addfile(cabecera, entrada)
                if entrada.read(1):
                    raise ValueError(f"El archivo creció mientras se preparaba: {fila['ruta']}")
    salida.flush()
    salida.seek(0)


def recibir_y_subir(entrada):
    """Recibe el snapshot, carga en lote y relee únicamente las rutas declaradas."""
    with tempfile.TemporaryDirectory(prefix=f"hidrovigia-msp-{uuid.uuid4().hex}-") as temporal:
        raiz = Path(temporal)
        datos = raiz / "datos"
        datos.mkdir()
        esperados = None
        recibidos = set()
        with tarfile.open(fileobj=entrada, mode="r|") as paquete:
            for miembro in paquete:
                if esperados is None:
                    if (miembro.name != NOMBRE_MANIFIESTO or not miembro.isfile()
                            or miembro.size > 10 * 1024 * 1024):
                        raise ValueError("El paquete debe empezar por un manifiesto regular")
                    with paquete.extractfile(miembro) as fuente:
                        manifiesto = json.load(fuente)
                    validar_manifiesto(manifiesto)
                    esperados = {fila["ruta"]: fila for fila in manifiesto}
                    continue
                ruta = validar_ruta(miembro.name)
                if (not miembro.isfile() or ruta not in esperados or ruta in recibidos
                        or miembro.size != esperados[ruta]["bytes"]):
                    raise ValueError(f"Miembro inesperado o inválido en paquete: {ruta}")
                destino = datos / ruta
                destino.parent.mkdir(parents=True, exist_ok=True)
                with paquete.extractfile(miembro) as fuente, destino.open("xb") as salida:
                    resumen = hashlib.sha256()
                    longitud = 0
                    while bloque := fuente.read(1024 * 1024):
                        salida.write(bloque)
                        resumen.update(bloque)
                        longitud += len(bloque)
                if (longitud != esperados[ruta]["bytes"]
                        or resumen.hexdigest() != esperados[ruta]["sha256"]):
                    raise ValueError(f"El snapshot difiere del manifiesto: {ruta}")
                recibidos.add(ruta)
        if esperados is None or recibidos != set(esperados):
            raise ValueError("El paquete está incompleto")

        base = ["hdfs", "dfs"]
        subprocess.run(base + ["-mkdir", "-p", DESTINO], check=True, stdout=sys.stderr)
        # Las carpetas del snapshot contienen exclusivamente archivos seleccionados.
        fuentes = [str(ruta) for ruta in sorted(datos.iterdir())]
        subprocess.run(base + ["-put", "-f", *fuentes, DESTINO],
                       check=True, stdout=sys.stderr)
        lecturas = raiz / "lecturas"
        grupos = {}
        for fila in manifiesto:
            carpeta = str(PurePosixPath(fila["ruta"]).parent)
            grupos.setdefault(carpeta, []).append(fila)
        for carpeta, filas in sorted(grupos.items()):
            copia = lecturas / carpeta
            copia.mkdir(parents=True, exist_ok=True)
            rutas = [f"{DESTINO}/{fila['ruta']}" for fila in filas]
            subprocess.run(base + ["-get", "-f", *rutas, str(copia)],
                           check=True, stdout=sys.stderr)
            for fila in filas:
                archivo = copia / PurePosixPath(fila["ruta"]).name
                if archivo.is_symlink() or not archivo.is_file():
                    raise ValueError(f"La lectura HDFS no devolvió el archivo: {fila['ruta']}")
                with archivo.open("rb") as fuente:
                    lectura = huella(fuente)
                if lectura != {"bytes": fila["bytes"], "sha256": fila["sha256"]}:
                    raise ValueError(f"La lectura HDFS difiere del archivo local: {fila['ruta']}")
        return {"destino": DESTINO,
                "verificado_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "archivos": manifiesto}


def programa_remoto():
    """Envía el mismo receptor y validadores probados, sin instalar código remoto."""
    importaciones = (
        "import hashlib, json, os, stat, subprocess, sys, tarfile, tempfile, uuid\n"
        "from pathlib import Path, PurePosixPath\n"
        "from datetime import datetime, timezone\n"
    )
    constantes = (f"DESTINO = {DESTINO!r}\n"
                  f"ARCHIVOS_RAIZ = {ARCHIVOS_RAIZ!r}\n"
                  f"EXTENSIONES = {EXTENSIONES!r}\n"
                  f"NOMBRE_MANIFIESTO = {NOMBRE_MANIFIESTO!r}\n")
    funciones = "\n".join(inspect.getsource(funcion) for funcion in
                          (validar_ruta, huella, validar_manifiesto, recibir_y_subir))
    ejecucion = (
        '\ntry:\n'
        '    print(json.dumps(recibir_y_subir(sys.stdin.buffer), ensure_ascii=False))\n'
        'except Exception as error:\n'
        '    print(f"Error remoto: {error}", file=sys.stderr)\n'
        '    sys.exit(1)\n'
    )
    return importaciones + constantes + funciones + ejecucion


def _ejecutar(directorio):
    directorio = Path(directorio)
    inventario,_=validar_artefactos(directorio)
    manifiesto = seleccionar_archivos(directorio)
    originales={f['ruta'] for f in inventario['gacetas'] if f['estado']=='descargado'}
    if not originales<={f['ruta'] for f in manifiesto}:
        raise ValueError('La selección HDFS no contiene todos los originales del inventario')
    comando = ["docker", "compose", "exec", "-T", "-e", "HADOOP_USER_NAME=hadoop",
               "-e", "HADOOP_CLIENT_OPTS=-Xmx128m", "namenode", "python3", "-c",
               programa_remoto()]
    with tempfile.TemporaryFile() as paquete:
        crear_paquete(directorio, manifiesto, paquete)
        resultado = subprocess.run(comando, cwd=RAIZ, stdin=paquete,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if resultado.returncode:
        detalle = resultado.stderr.decode("utf-8", errors="replace").strip()
        raise ValueError(f"Falló la carga HDFS (código {resultado.returncode}): {detalle}")
    recibo = json.loads(resultado.stdout)
    if (not isinstance(recibo, dict) or recibo.get("archivos") != manifiesto
            or recibo.get("destino") != DESTINO or not recibo.get("verificado_utc")):
        raise ValueError("El receptor no confirmó el manifiesto completo")
    destino = directorio / "carga_hdfs.json"
    temporal = directorio / f".carga_hdfs.{uuid.uuid4().hex}.tmp"
    try:
        temporal.write_text(json.dumps(recibo, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        temporal.replace(destino)
    finally:
        temporal.unlink(missing_ok=True)
    print(f"HDFS verificado: {len(manifiesto)} archivos; {DESTINO}")
    return recibo


def ejecutar(directorio):
    with FileLock(Path(directorio)/".descarga.lock",timeout=0):
        return _ejecutar(directorio)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directorio", type=Path, default=RAIZ / "data/msp",
                        help="Directorio local con PDF, inventarios y tablas")
    args = parser.parse_args(argv)
    try:
        ejecutar(args.directorio)
    except (OSError, ValueError, KeyError, tarfile.TarError, subprocess.SubprocessError, BloqueoOcupado) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
