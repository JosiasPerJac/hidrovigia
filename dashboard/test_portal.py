"""Pruebas del servidor local sin depender de una reproducción de Kafka."""

import gzip
import json
import unittest
from http.server import ThreadingHTTPServer
from threading import Thread
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import servidor


class PortalPruebas(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.http = ThreadingHTTPServer(("127.0.0.1", 0), servidor.Portal)
        cls.hilo = Thread(target=cls.http.serve_forever, daemon=True)
        cls.hilo.start()

    @classmethod
    def tearDownClass(cls):
        cls.http.shutdown()
        cls.hilo.join()
        cls.http.server_close()

    def leer(self, ruta, codificacion="identity"):
        url = f"http://127.0.0.1:{self.http.server_port}{ruta}"
        with urlopen(Request(url, headers={"Accept-Encoding": codificacion}), timeout=5) as resp:
            contenido = resp.read()
            self.assertEqual(int(resp.headers["Content-Length"]), len(contenido))
            return resp.headers, contenido

    def test_html_comprimido_y_compatibilidad(self):
        cabecera, normal = self.leer("/", "gzip;q=0, identity")
        self.assertIsNone(cabecera.get("Content-Encoding"))
        cabecera, comprimido = self.leer("/", "br, gzip, deflate")
        self.assertEqual(cabecera["Vary"], "Accept-Encoding")
        self.assertEqual(cabecera["Content-Encoding"], "gzip")
        self.assertLess(len(comprimido), len(normal))
        self.assertEqual(gzip.decompress(comprimido), normal)

    def test_json_sin_mezclar_respuestas(self):
        with patch.object(servidor, "obtener_corte") as corte:
            for nombre in ("dengue", "lepto", "dengue"):
                corte.return_value = {"enfermedad": nombre, "alertas": list(range(500))}
                _, datos = self.leer("/api/corte?enfermedad=" + nombre, "gzip")
                self.assertEqual(json.loads(gzip.decompress(datos)), corte.return_value)

    def test_imagen_y_salud_sin_compresion(self):
        for ruta in ("/napo.jpg", "/salud"):
            cabecera, _ = self.leer(ruta, "gzip")
            self.assertIsNone(cabecera.get("Content-Encoding"))

    def test_metricas_ausentes_no_bloquean_portal(self):
        with patch("datos.obtener", return_value=None):
            with self.assertRaises(HTTPError) as error:
                self.leer("/api/metricas")
            self.assertEqual(error.exception.code, 503)
            self.assertIn("HDFS", json.load(error.exception)["error"])
            self.assertIn("HidroVigía", self.leer("/")[1].decode())

    def test_rechaza_filtros_invalidos(self):
        for ruta in ("/api/corte?enfermedad=otra", "/api/serie?ventana=999"):
            with patch.object(servidor, "cargar_geometria", return_value={"01": {}}):
                with self.assertRaises(HTTPError) as error:
                    self.leer(ruta)
                self.assertEqual(error.exception.code, 400)
