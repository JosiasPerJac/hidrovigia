import email.message
import http.client
import io
import json
import re
import struct
import tempfile
import unittest
import urllib.error
from datetime import date, timedelta
from pathlib import Path
from unittest import mock

import imagecodecs
import numpy as np
from shapely.geometry import box

from ingesta.chirps import chirps as ch
from ingesta.comun.archivos import leer_csv
from ingesta.comun.malla import CODIGOS, fijar_pesos, pesos_area


SIN_DATO = np.full(7200, ch.SIN_DATO, dtype="<f4")
FILA_VACIA = imagecodecs.lzw_encode(SIN_DATO.tobytes())


def provincias_sinteticas():
    salida = []
    for n, cod in enumerate(CODIGOS):
        if cod == "20":
            geometria = box(-90.5, -0.6, -90.4, -0.5)
        else:
            oeste = -80.0 + 0.1 * (n % 6)
            norte = -1.0 - 0.1 * (n // 6)
            ancho = 0.1 if n == 0 else 0.05
            geometria = box(oeste, norte - 0.05, oeste + ancho, norte)
        salida.append({"provincia_cod": cod, "provincia": f"P{cod}", "area_km2": None, "geometria": geometria})
    return salida


def fila_de(lat):
    return round((60 - lat) / 0.05)


def columna_de(lon):
    return round((lon + 180) / 0.05)


SIN_DATO_EN = (fila_de(-1.0), columna_de(-79.95))  # segundo píxel de la provincia 01


def valores_fila(fila, escala=1.0):
    datos = SIN_DATO.copy()
    if fila_de(-0.5) <= fila <= fila_de(-1.4):
        columnas = np.arange(columna_de(-90.6), columna_de(-79.3))
        datos[columnas] = (columnas % 10 + 0.5) * escala
        if fila == SIN_DATO_EN[0]:
            datos[SIN_DATO_EN[1]] = ch.SIN_DATO
    return datos


def tiff_sintetico(escala=1.0, enlace=ch.PUNTO_ENLACE, valor_extra=None, relleno_final=0, exceso=0):
    franjas = []
    for fila in range(2400):
        if fila_de(-0.5) <= fila <= fila_de(-1.4):
            datos = valores_fila(fila, escala)
            if valor_extra is not None and fila == fila_de(-1.0):
                datos[columna_de(-79.85)] = valor_extra
            crudo = datos.tobytes()
            if fila == fila_de(-1.0):
                # Una fila cuyo flujo LZW produce bytes de más (exceso > 0) o de menos.
                crudo = crudo + b"\x01" * exceso if exceso >= 0 else crudo[:exceso]
            franjas.append(imagecodecs.lzw_encode(crudo))
        else:
            franjas.append(FILA_VACIA)
    cuerpo = bytearray(b"II*\x00\0\0\0\0")
    desplazamientos = []
    for franja in franjas:
        desplazamientos.append(len(cuerpo))
        cuerpo += franja
    # Como en los archivos de UCSB: directorio al final, seguido de sus arreglos.
    ifd = len(cuerpo)
    pos_desp = ifd + 2 + 12 * 12 + 4
    pos_cuentas = pos_desp + 4 * 2400
    pos_escala = pos_cuentas + 4 * 2400
    pos_enlace = pos_escala + 8 * 3
    entradas = [(256, 3, 1, struct.pack("<HH", 7200, 0)), (257, 3, 1, struct.pack("<HH", 2400, 0)),
                (258, 3, 1, struct.pack("<HH", 32, 0)), (259, 3, 1, struct.pack("<HH", 5, 0)),
                (273, 4, 2400, struct.pack("<I", pos_desp)), (277, 3, 1, struct.pack("<HH", 1, 0)),
                (278, 3, 1, struct.pack("<HH", 1, 0)), (279, 4, 2400, struct.pack("<I", pos_cuentas)),
                (284, 3, 1, struct.pack("<HH", 1, 0)), (339, 3, 1, struct.pack("<HH", 3, 0)),
                (33550, 12, 3, struct.pack("<I", pos_escala)), (33922, 12, 6, struct.pack("<I", pos_enlace))]
    cuerpo += struct.pack("<H", len(entradas))
    for etiqueta, tipo, cuenta, valor in entradas:
        cuerpo += struct.pack("<HHI", etiqueta, tipo, cuenta) + valor
    cuerpo += b"\0\0\0\0"
    cuerpo += struct.pack("<2400I", *desplazamientos)
    cuerpo += struct.pack("<2400I", *(len(f) for f in franjas))
    cuerpo += struct.pack("<3d", 0.05000000074505806, 0.05000000074505806, 0.0)
    cuerpo += struct.pack("<6d", *enlace)
    assert len(cuerpo) == pos_enlace + 48
    cuerpo += b"\0" * relleno_final  # aleja el directorio de la cola del archivo
    cuerpo[4:8] = struct.pack("<I", ifd)
    return bytes(cuerpo)


class Respuesta(io.BytesIO):
    def __init__(self, contenido, estado, cabeceras):
        super().__init__(contenido)
        self.status = estado
        self.headers = email.message.Message()
        for clave, valor in cabeceras.items():
            self.headers[clave] = valor

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class Servidor:
    """Simula UCSB: listados, rangos con If-Range y versiones por ETag."""

    def __init__(self, archivos, listados):
        self.archivos = archivos  # url -> (bytes, etag)
        self.listados = listados  # url -> html
        self.peticiones = []
        self.errores = []
        self.sin_multirango = False

    def __call__(self, peticion, timeout):
        url = peticion.full_url
        self.peticiones.append((url, peticion.get_header("Range")))
        if self.errores:
            codigo = self.errores.pop(0)
            raise urllib.error.HTTPError(url, codigo, "x", email.message.Message(), io.BytesIO(b""))
        if url in self.listados:
            return Respuesta(self.listados[url].encode(), 200, {})
        if url not in self.archivos:
            raise urllib.error.HTTPError(url, 404, "x", email.message.Message(), io.BytesIO(b""))
        contenido, etag = self.archivos[url]
        rango = peticion.get_header("Range")
        si = peticion.get_header("If-range")
        if not rango or (si and si != etag):
            return Respuesta(contenido, 200, {"ETag": etag})
        n = len(contenido)
        partes = []
        for especificacion in rango.removeprefix("bytes=").split(","):
            a, b = re.fullmatch(r"(\d*)-(\d+)", especificacion).groups()
            if a == "":  # rango de sufijo: últimos b bytes
                a, b = max(0, n - int(b)), n - 1
            partes.append((int(a), min(int(b), n - 1)))
        if len(partes) > 1:
            if self.sin_multirango:
                return Respuesta(contenido, 200, {"ETag": etag})
            limite = "0000000000000001"
            cuerpo = b"".join(f"\r\n--{limite}\r\nContent-Type: image/tiff\r\nContent-Range: bytes {a}-{b}/{n}"
                              f"\r\n\r\n".encode() + contenido[a:b + 1] for a, b in partes)
            return Respuesta(cuerpo + f"\r\n--{limite}--\r\n".encode(), 206,
                             {"ETag": etag, "Content-Type": f"multipart/byteranges; boundary={limite}"})
        (a, b), = partes
        return Respuesta(contenido[a:b + 1], 206, {"ETag": etag, "Content-Range": f"bytes {a}-{b}/{n}",
                                                    "Last-Modified": "Fri, 13 Nov 2026 21:31:14 GMT"})


def cliente(servidor):
    return ch.Cliente(abrir=servidor, dormir=lambda s: None, pausa=0)


VENTANAS = {"continente": {"fila0": fila_de(-1.0), "fila1": fila_de(-1.35), "col0": columna_de(-80.0),
                           "col1": columna_de(-79.5)},
            "galapagos": {"fila0": fila_de(-0.5), "fila1": fila_de(-0.55), "col0": columna_de(-90.5),
                          "col1": columna_de(-90.45)}}


class LecturaTest(unittest.TestCase):
    def setUp(self):
        self.fecha = date(2026, 10, 31)
        self.contenido = tiff_sintetico()
        self.servidor = Servidor({ch.url_dia(self.fecha): (self.contenido, '"v1"')}, {})

    def test_lee_solo_las_franjas_de_ecuador(self):
        recortes, meta = ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS)
        v = VENTANAS["continente"]
        esperado = np.stack([valores_fila(f)[v["col0"]:v["col1"] + 1] for f in range(v["fila0"], v["fila1"] + 1)])
        np.testing.assert_array_equal(recortes["continente"], esperado)
        self.assertEqual(recortes["galapagos"].shape, (2, 2))
        # Cola con el directorio y bloque de franjas: dos peticiones por día.
        self.assertEqual([r for _, r in self.servidor.peticiones][0], f"bytes=-{ch.COLA}")
        self.assertEqual(len(self.servidor.peticiones), 2)
        self.assertEqual(meta["ifd_localizado_en"], "cola")
        a, b = meta["rango_franjas"]
        self.assertLess(b - a + 1, len(self.contenido) / 20)
        self.assertEqual(meta["etag"], '"v1"')

    def test_con_prevision_lee_el_dia_en_una_peticion(self):
        _, referencia = ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS)
        self.servidor.peticiones.clear()
        with mock.patch.object(ch, "MARGEN", 64):
            recortes, meta = ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS,
                                              previsto=referencia["rango_franjas"])
        self.assertEqual(len(self.servidor.peticiones), 1)
        self.assertEqual(meta["lectura"], "multirango")
        for clave in ("rango_franjas", "sha256_franjas", "sha256_metadatos", "ifd", "bytes_archivo"):
            self.assertEqual(meta[clave], referencia[clave])
        self.assertEqual(recortes["galapagos"].shape, (2, 2))

    def test_prevision_desviada_pide_las_franjas_aparte(self):
        _, referencia = ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS)
        self.servidor.peticiones.clear()
        a, b = referencia["rango_franjas"]
        with mock.patch.object(ch, "MARGEN", 64):
            recortes, meta = ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS, previsto=[a + 500, b + 500])
        self.assertEqual(len(self.servidor.peticiones), 2)
        self.assertEqual(self.servidor.peticiones[1][1], f"bytes={a}-{b}")
        self.assertEqual(meta["lectura"], "multirango+franjas")
        self.assertEqual(meta["sha256_franjas"], referencia["sha256_franjas"])

    def test_sin_soporte_de_varios_rangos_vuelve_a_dos_peticiones(self):
        _, referencia = ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS)
        self.servidor.peticiones.clear()
        self.servidor.sin_multirango = True
        c = cliente(self.servidor)
        with mock.patch.object(ch, "MARGEN", 64):
            _, meta = ch.descargar_dia(c, self.fecha, VENTANAS, previsto=referencia["rango_franjas"])
            self.assertFalse(c.multirango)
            self.assertEqual(meta["lectura"], "cola+franjas")
            self.assertEqual(len(self.servidor.peticiones), 3)
            ch.descargar_dia(c, self.fecha, VENTANAS, previsto=referencia["rango_franjas"])
        self.assertEqual(len(self.servidor.peticiones), 5)

    def test_separa_partes_multirango_por_longitud(self):
        cuerpo = (b"\r\n--X\r\nContent-Range: bytes 2-5/10\r\n\r\n\r\n--X\r\n"
                  b"\r\n--X\r\nContent-Range: bytes 8-9/10\r\n\r\nab\r\n--X--\r\n")
        self.assertEqual(ch.partes_multirango(cuerpo, "multipart/byteranges; boundary=X"),
                         [(2, 5, 10, b"\r\n--X"[:4]), (8, 9, 10, b"ab")])
        with self.assertRaises(ValueError):
            ch.partes_multirango(cuerpo[:40], "multipart/byteranges; boundary=X")

    def test_corte_de_respuesta_se_reintenta(self):
        intentos = []

        def abrir(peticion, timeout):
            intentos.append(1)
            if len(intentos) == 1:
                raise http.client.IncompleteRead(b"", 10)
            return self.servidor(peticion, timeout)
        c = ch.Cliente(abrir=abrir, dormir=lambda s: None, pausa=0)
        recortes, _ = ch.descargar_dia(c, self.fecha, VENTANAS)
        self.assertEqual(recortes["galapagos"].shape, (2, 2))
        self.assertEqual(len(intentos), 3)

    def test_si_el_directorio_no_esta_en_la_cola_usa_la_cabecera(self):
        contenido = tiff_sintetico(relleno_final=ch.COLA + 100)
        self.servidor.archivos[ch.url_dia(self.fecha)] = (contenido, '"v1"')
        recortes, meta = ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS)
        self.assertEqual(meta["ifd_localizado_en"], "cabecera")
        self.assertEqual([r for _, r in self.servidor.peticiones][1], "bytes=0-7")
        self.assertEqual(recortes["galapagos"].shape, (2, 2))

    def test_rechaza_otra_georreferencia(self):
        otro = tiff_sintetico(enlace=(0.0, 0.0, 0.0, -180.0, 50.0, 0.0))
        self.servidor.archivos[ch.url_dia(self.fecha)] = (otro, '"v1"')
        with self.assertRaisesRegex(ValueError, "Georreferencia"):
            ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS)

    def test_cambio_de_version_entre_rangos(self):
        servidor = self.servidor
        original = servidor.__call__

        def cambiar(peticion, timeout):
            respuesta = original(peticion, timeout)
            servidor.archivos[ch.url_dia(self.fecha)] = (self.contenido, '"v2"')
            return respuesta
        with self.assertRaises(ch.ArchivoCambiado):
            ch.descargar_dia(ch.Cliente(abrir=cambiar, dormir=lambda s: None, pausa=0), self.fecha, VENTANAS)

    def test_fila_con_bytes_de_mas_se_recorta_y_se_registra(self):
        # Caso real: 2025-08-14, fila 1288, 30 bytes de más tras los 28 800 de la fila.
        self.servidor.archivos[ch.url_dia(self.fecha)] = (tiff_sintetico(exceso=30), '"v1"')
        recortes, meta = ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS)
        v = VENTANAS["continente"]
        esperado = np.stack([valores_fila(f)[v["col0"]:v["col1"] + 1] for f in range(v["fila0"], v["fila1"] + 1)])
        np.testing.assert_array_equal(recortes["continente"], esperado)
        self.assertEqual(meta["filas_con_exceso"], {str(fila_de(-1.0)): 30})
        _, normal = ch.descargar_dia(cliente(Servidor({ch.url_dia(self.fecha): (self.contenido, '"v1"')}, {})),
                                     self.fecha, VENTANAS)
        self.assertEqual(normal["filas_con_exceso"], {})

    def test_fila_incompleta_o_con_exceso_grande_se_rechaza(self):
        for exceso in (-4, ch.EXCESO_MAXIMO + 4):
            self.servidor.archivos[ch.url_dia(self.fecha)] = (tiff_sintetico(exceso=exceso), '"v1"')
            with self.assertRaisesRegex(ValueError, "no se decodificó"):
                ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS)

    def test_rechaza_lluvia_negativa_que_no_es_sin_dato(self):
        self.servidor.archivos[ch.url_dia(self.fecha)] = (tiff_sintetico(valor_extra=-5.0), '"v1"')
        with self.assertRaisesRegex(ValueError, "fuera de rango"):
            ch.descargar_dia(cliente(self.servidor), self.fecha, VENTANAS)

    def test_429_y_5xx_esperan_y_reintentan(self):
        esperas = []
        self.servidor.errores = [429, 503]
        c = ch.Cliente(abrir=self.servidor, dormir=esperas.append, pausa=0)
        ch.descargar_dia(c, self.fecha, VENTANAS)
        self.assertEqual([e for e in esperas if e >= 1], [10, 30])
        self.assertEqual(c.pausa, 0.5)

    def test_listado_extrae_fechas_del_anio(self):
        html = b'<a href="chirps-v3.0.rnl.2026.01.02.tif">chirps-v3.0.rnl.2026.01.02.tif</a>' \
               b'<a href="chirps-v3.0.rnl.2026.10.31.tif">x</a><a href="otro.tif">'
        self.assertEqual(ch.fechas_listadas(html, 2026), {date(2026, 1, 2), date(2026, 10, 31)})
        with self.assertRaises(ValueError):
            ch.fechas_listadas(html, 2025)


class ExtremoAExtremoTest(unittest.TestCase):
    def setUp(self):
        self.temporal = tempfile.TemporaryDirectory()
        self.dir = Path(self.temporal.name)
        fechas = [date(2019, 12, 1) + timedelta(days=i) for i in range(14)]
        self.ausente = date(2019, 12, 10)
        archivos = {ch.url_dia(f): (tiff_sintetico(escala=1 + i), f'"e{i}"')
                    for i, f in enumerate(fechas) if f != self.ausente}
        html = "".join(f'<a href="{ch.nombre_archivo(f)}">' for f in fechas if f != self.ausente)
        self.servidor = Servidor(archivos, {f"{ch.BASE}/2019/": html})

        def preparar(directorio, esperado=None):
            return fijar_pesos(directorio / "pesos_pixeles.csv", pesos_area(provincias_sinteticas(), ch.MALLA),
                               esperado)
        self.parche = mock.patch.object(ch, "preparar_pesos", preparar)
        self.parche.start()

    def tearDown(self):
        self.parche.stop()
        self.temporal.cleanup()

    def test_descarga_reanudable_y_tablas(self):
        estado = ch._descargar(self.dir, fin=date(2019, 12, 14), cliente=cliente(self.servidor))
        self.assertEqual(estado["faltantes"], ["2019-12-10"])
        n = len(self.servidor.peticiones)
        # Listado, dos peticiones el primer día y una por cada uno de los otros doce.
        self.assertEqual(n, 1 + 2 + 12)
        ch._descargar(self.dir, cliente=cliente(self.servidor))
        self.assertEqual(len(self.servidor.peticiones), n)  # corte y faltantes ya fijados: sin peticiones
        control = ch._procesar(self.dir)
        semanal = {(f["provincia_cod"], f["semana_epi"]): f for f in leer_csv(self.dir / "lluvia_semanal.csv")}
        self.assertEqual(semanal[("01", "49")]["estado"], "completa")
        self.assertEqual(semanal[("01", "50")]["estado"], "incompleta")
        self.assertEqual(semanal[("01", "50")]["lluvia_mm"], "")
        # Provincia 01: un píxel con dato (columna -80.0) y otro sin dato; valor diario = (col%10+0.5)*escala.
        valor = (columna_de(-80.0) % 10 + 0.5)
        self.assertAlmostEqual(float(semanal[("01", "49")]["lluvia_mm"]), valor * sum(range(1, 8)), places=3)
        diario = {(f["provincia_cod"], f["fecha"]): f for f in leer_csv(self.dir / "lluvia_diaria.csv")}
        self.assertEqual(diario[("01", "2019-12-01")]["fraccion_area"], "0.5000")
        self.assertEqual(diario[("02", "2019-12-01")]["fraccion_area"], "1.0000")
        self.assertEqual(diario[("05", "2019-12-10")]["estado"], "sin_archivo")
        self.assertEqual(control["controles"]["dias_sin_archivo"], ["2019-12-10"])
        self.assertEqual(control["controles"]["filas_con_bytes_de_mas"], {})
        with np.load(self.dir / "recortes/chirps_v3_rnl_2019.npz", allow_pickle=False) as datos:
            self.assertEqual(len(datos["fechas"]), 13)
        self.assertIn("listados/rnl_2019.html", control["archivos"])
        ch.validar_control(self.dir)
        with self.assertRaises(ValueError):
            ch._descargar(self.dir, fin=date(2019, 12, 13), cliente=cliente(self.servidor))

    def test_reanudar_no_reescribe_faltantes_con_un_listado_nuevo(self):
        ch._descargar(self.dir, fin=date(2019, 12, 14), cliente=cliente(self.servidor))
        self.servidor.listados[f"{ch.BASE}/2019/"] = ch.nombre_archivo(date(2019, 12, 1))  # listado truncado
        estado = ch._descargar(self.dir, cliente=cliente(self.servidor))
        self.assertEqual(estado["faltantes"], ["2019-12-10"])
        control = ch._procesar(self.dir)
        self.assertEqual(control["controles"]["dias_descargados"], 13)

    def test_rechaza_cache_de_otras_ventanas_y_contradicciones(self):
        ch._descargar(self.dir, fin=date(2019, 12, 14), cliente=cliente(self.servidor))
        ventanas = json.loads((self.dir / "cache/ventanas.json").read_text())
        (self.dir / "estado.json").unlink()
        desplazadas = {z: {**v, "col0": v["col0"] + 1, "col1": v["col1"] + 1} for z, v in ventanas.items()}
        (self.dir / "cache/ventanas.json").write_text(json.dumps(desplazadas))
        with self.assertRaisesRegex(ValueError, "otras ventanas"):
            ch._descargar(self.dir, fin=date(2019, 12, 14), cliente=cliente(self.servidor))
        # Recortes heredados sin ventanas registradas ni estado previo tampoco se reutilizan.
        (self.dir / "cache/ventanas.json").unlink()
        with self.assertRaisesRegex(ValueError, "sin ventanas registradas"):
            ch._descargar(self.dir, fin=date(2019, 12, 14), cliente=cliente(self.servidor))

    def test_procesar_rechaza_un_faltante_con_recorte(self):
        ch._descargar(self.dir, fin=date(2019, 12, 14), cliente=cliente(self.servidor))
        fuente = ch.ruta_cache(self.dir, date(2019, 12, 9))
        ch.ruta_cache(self.dir, self.ausente).write_bytes(fuente.read_bytes())
        with self.assertRaisesRegex(ValueError, "sin archivo"):
            ch._procesar(self.dir)

    def test_procesar_exige_descarga_completa(self):
        ch._descargar(self.dir, fin=date(2019, 12, 14), cliente=cliente(self.servidor))
        next((self.dir / "cache/2019").glob("*.npz")).write_bytes(b"roto")
        with self.assertRaisesRegex(ValueError, "completar la descarga"):
            ch._procesar(self.dir)


if __name__ == "__main__":
    unittest.main()
