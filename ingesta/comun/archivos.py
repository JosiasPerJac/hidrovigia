"""Escritura atómica, huellas SHA-256 y lectura de tablas compartidas por las ingestas."""

import csv
import hashlib
import io
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path


def ahora():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sha256(ruta):
    with Path(ruta).open("rb") as entrada:
        return hashlib.file_digest(entrada, "sha256").hexdigest()


def huella(ruta):
    ruta = Path(ruta)
    return {"bytes": ruta.stat().st_size, "sha256": sha256(ruta)}


def _temporal(ruta):
    return ruta.with_name(f".{ruta.name}.{uuid.uuid4().hex}.tmp")


def escribir_bytes(ruta, contenido):
    ruta = Path(ruta)
    ruta.parent.mkdir(parents=True, exist_ok=True)
    temporal = _temporal(ruta)
    try:
        temporal.write_bytes(contenido)
        temporal.replace(ruta)
    finally:
        temporal.unlink(missing_ok=True)


def guardar_json(ruta, datos):
    texto = json.dumps(datos, ensure_ascii=False, allow_nan=False, indent=2) + "\n"
    escribir_bytes(ruta, texto.encode("utf-8"))


def leer_json(ruta):
    return json.loads(Path(ruta).read_text(encoding="utf-8"))


def texto_csv(campos, filas):
    salida = io.StringIO(newline="")
    escritor = csv.DictWriter(salida, fieldnames=campos, extrasaction="raise", lineterminator="\n")
    escritor.writeheader()
    escritor.writerows(filas)
    return salida.getvalue().encode("utf-8")


def escribir_csv(ruta, campos, filas):
    escribir_bytes(ruta, texto_csv(campos, filas))


def leer_csv(ruta):
    with Path(ruta).open(encoding="utf-8", newline="") as entrada:
        return list(csv.DictReader(entrada))


def guardar_npz(ruta, **arreglos):
    """Guarda arreglos NumPy comprimidos sin objetos serializados con pickle."""
    import numpy as np

    ruta = Path(ruta)
    ruta.parent.mkdir(parents=True, exist_ok=True)
    temporal = _temporal(ruta)
    try:
        with temporal.open("wb") as salida:
            np.savez_compressed(salida, **arreglos)
        temporal.replace(ruta)
    finally:
        temporal.unlink(missing_ok=True)


def decimal(valor, digitos=3):
    """Texto decimal estable para CSV; vacío significa valor desconocido."""
    if valor is None:
        return ""
    return f"{round(float(valor), digitos):.{digitos}f}"
