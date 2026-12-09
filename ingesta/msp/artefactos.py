"""Comprueba que fuentes, controles y tablas pertenecen a la misma ejecución."""

import hashlib
import json
from pathlib import Path, PurePosixPath


TABLAS={'dengue.csv','leptospirosis.csv','documentos.csv'}


def sha_archivo(ruta):
    with Path(ruta).open('rb') as entrada:
        return hashlib.file_digest(entrada,'sha256').hexdigest()


def validar_artefactos(directorio):
    directorio=Path(directorio)
    control=json.loads((directorio/'tablas/control.json').read_text(encoding='utf-8'))
    if control.get('inventario_sha256')!=sha_archivo(directorio/'inventario.json'):
        raise ValueError('El inventario cambió: repetir la extracción antes de consumir tablas')
    huellas=control.get('tablas_sha256',{})
    if set(huellas)!=TABLAS:
        raise ValueError('El control no acredita todas las tablas requeridas')
    for nombre,resumen in huellas.items():
        ruta=directorio/'tablas'/nombre
        if ruta.is_symlink() or not ruta.is_file() or sha_archivo(ruta)!=resumen:
            raise ValueError(f'Tabla ausente o de otra ejecución: {nombre}')
    inventario=json.loads((directorio/'inventario.json').read_text(encoding='utf-8'))
    for f in inventario['gacetas']:
        if f['estado']!='descargado':
            continue
        partes=PurePosixPath(f['ruta']).parts
        if len(partes)!=2 or partes[0]!='pdf' or partes[1].startswith('.') or not partes[1].endswith('.pdf'):
            raise ValueError('Ruta de original inválida en inventario')
        ruta=directorio/f['ruta']
        if (ruta.is_symlink() or ruta.parent.is_symlink() or not ruta.is_file()
                or sha_archivo(ruta)!=f['sha256']):
            raise ValueError(f'Falta o cambió el original: {f["ruta"]}')
    return inventario,control
