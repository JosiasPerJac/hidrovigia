"""Pruebas de índices y descargas con documentos sintéticos y HTTP local."""

import hashlib
import io
import json
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from pypdf import PdfWriter
from filelock import Timeout

from ingesta.msp.fuentes import extraer_gacetas, extraer_indices, normalizar_url
from ingesta.msp.descargar_gacetas import Almacen, completar_inventario, descargar_pdf, ejecutar


BASE = "https://www.salud.gob.ec/"


class IndicesTest(unittest.TestCase):
    def test_indices_anuales_solo_desde_etiquetas_oficiales(self):
        html = '<a href="/archivo-2020/">Gacetas del 202<strong>0</strong></a>'
        html += '<a href="/2025/logo.png">Logo</a>'
        html += '<a href="/otro/">GACETAS DEL 2026</a>'
        self.assertEqual(extraer_indices(html, BASE), {2020: BASE + "archivo-2020/", 2026: BASE + "otro/"})

    def test_etiquetas_antiguas_anidadas_y_anio_de_subida_distinto(self):
        html = '<h4>Gacetas Vectoriales SE 53-2020.<a href="/wp-content/uploads/2021/01/a.pdf">Click aquí</a></h4>'
        html += '<h4>Gacetas Vectoriales SE 19-2020.<a href="/b.pdf">Click aquí</a>'
        html += '<h4>Gacetas Vectoriales SE 18-2020.<a href="/c.pdf">Click aquí</a></h4></h4>'
        filas, omitidos = extraer_gacetas(html, BASE, "vectoriales", 2020)
        self.assertEqual([f["semana_epi"] for f in filas], [18, 19, 53])
        self.assertTrue(all(f["anio"] == 2020 for f in filas))
        self.assertEqual(omitidos, [])

    def test_etiqueta_partida_y_nombre_de_archivo_no_determina_semana(self):
        html = '<td><a href="/39-1.pdf">Gaceta Vectoriales SE – 40 – </a><a href="/39-1.pdf">2026</a></td>'
        html += '<td><a href="/17.pdf">Gaceta Vectoriales SE – 7 – 2026</a></td>'
        filas, _ = extraer_gacetas(html, BASE, "vectoriales", 2026)
        self.assertEqual([(f["semana_epi"], f["url"]) for f in filas], [(7, BASE + "17.pdf"), (40, BASE + "39-1.pdf")])

    def test_no_incluye_fiebre_amarilla_ni_reasigna_otro_anio(self):
        html = '<td><a href="/a.pdf">Gaceta Fiebre Amarilla – 39 -2025</a></td>'
        html += '<td><a href="/b.pdf">Gaceta Vectoriales SE – 38 – 2024</a></td>'
        html += '<td><a href="/c.pdf">Gaceta Vectoriales SE – 37 – 2025</a></td>'
        filas, omitidos = extraer_gacetas(html, BASE, "vectoriales", 2025)
        self.assertEqual([f["semana_epi"] for f in filas], [37])
        self.assertEqual({f["motivo"] for f in omitidos}, {"otra_coleccion", "anio_no_coincide"})

    def test_mantiene_variantes_y_senala_enlace_sin_semana(self):
        html = '<p><a href="/a.pdf">Gaceta Zoonóticas SE – 25 – 2025</a></p>'
        html += '<p><a href="/b.pdf">Gaceta Zoonóticas SE – 25 – 2025</a></p>'
        html += '<p><a href="/c.pdf">Gaceta Zoonóticas sin semana</a></p>'
        filas, omitidos = extraer_gacetas(html, BASE, "zoonoticas", 2025)
        self.assertEqual(len(filas), 2)
        self.assertEqual(omitidos[0]["motivo"], "etiqueta_no_interpretable")

    def test_url_rechaza_dominios_externos_y_conserva_mayusculas(self):
        self.assertEqual(normalizar_url('/wp-content/CON-ñ.pdf#page=1', BASE), BASE + 'wp-content/CON-%C3%B1.pdf')
        for url in ['https://salud.gob.ec.ejemplo.org/a.pdf', 'file:///tmp/a.pdf', 'https://u:p@www.salud.gob.ec/a.pdf']:
            with self.subTest(url=url), self.assertRaises(ValueError):
                normalizar_url(url, BASE)


class InventarioTest(unittest.TestCase):
    def test_otro_proceso_no_puede_sustituir_inventarios_mientras_hay_descarga(self):
        with tempfile.TemporaryDirectory() as tmp:
            rutas = [Path(tmp)/n for n in ['inventario.json', 'inventario.csv', 'faltantes.csv']]
            for ruta in rutas:
                ruta.write_text('original', encoding='utf-8')
            codigo = (
                'import sys; from filelock import FileLock; '
                'lock=FileLock(sys.argv[1]); lock.acquire(); '
                'print("listo", flush=True); sys.stdin.read(); lock.release()'
            )
            with subprocess.Popen([sys.executable, '-u', '-c', codigo, str(Path(tmp)/'.descarga.lock')],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as otro:
                try:
                    self.assertEqual(otro.stdout.readline().strip(), 'listo')
                    with self.assertRaises(Timeout):
                        ejecutar(Path(tmp), [], [])
                    self.assertTrue(all(r.read_text() == 'original' for r in rutas))
                finally:
                    otro.communicate('', timeout=10)

    def test_huecos_no_son_ceros_y_no_anticipa_semanas_futuras(self):
        filas = [dict(serie='vectoriales', anio=2026, semana_epi=2, url=BASE+'a.pdf', estado='descargado'),
                 dict(serie='zoonoticas', anio=2026, semana_epi=1, url=BASE+'b.pdf', estado='error_http')]
        resultado = completar_inventario(filas, ['vectoriales', 'zoonoticas'], [2026], set())
        estados = {(f['serie'], f['semana_epi']): f['estado'] for f in resultado}
        self.assertEqual(estados[('vectoriales', 1)], 'sin_enlace_en_indices')
        self.assertEqual(estados[('zoonoticas', 1)], 'error_http')
        self.assertEqual(estados[('zoonoticas', 2)], 'sin_enlace_en_indices')
        self.assertNotIn(('vectoriales', 3), estados)
        self.assertFalse(any('casos' in f for f in resultado))

    def test_indice_fallido_impide_afirmar_ausencias(self):
        filas = [dict(serie='vectoriales', anio=2020, semana_epi=53, url=BASE+'a.pdf', estado='descargado')]
        resultado = completar_inventario(filas, ['vectoriales', 'zoonoticas'], [2020], {('zoonoticas', 2020)})
        self.assertEqual(len([f for f in resultado if f['serie']=='zoonoticas']), 53)
        self.assertEqual({f['estado'] for f in resultado if f['serie']=='zoonoticas'}, {'indice_no_disponible'})


class DescargaTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        buffer = io.BytesIO()
        escritor = PdfWriter()
        escritor.add_blank_page(width=100, height=100)
        escritor.write(buffer)
        cls.pdf = buffer.getvalue()
        cls.peticiones = []
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                cls.peticiones.append((self.path, self.headers.get('If-None-Match')))
                if self.path.startswith('/cortado.'):
                    self.send_response(200)
                    self.send_header('Transfer-Encoding', 'chunked')
                    self.end_headers()
                    self.wfile.write(b'100\r\n%PDF-truncado')
                    self.wfile.flush()
                    self.close_connection = True
                    return
                if self.path == '/404.pdf':
                    self.send_error(404)
                    return
                if self.path == '/html.pdf':
                    self.send_response(200); self.end_headers(); self.wfile.write(b'<html>Error</html>')
                    return
                if self.headers.get('If-None-Match') == '"v1"':
                    self.send_response(304); self.end_headers()
                    return
                self.send_response(200)
                self.send_header('ETag', '"v1"')
                self.send_header('Content-Type', 'application/pdf')
                self.end_headers()
                self.wfile.write(cls.pdf)
            def log_message(self, *_):
                pass
        cls.servidor = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        cls.hilo = threading.Thread(target=cls.servidor.serve_forever, daemon=True)
        cls.hilo.start()

    @classmethod
    def tearDownClass(cls):
        cls.servidor.shutdown()
        cls.servidor.server_close()
        cls.hilo.join()

    def test_descarga_real_http_cache_304_y_recupera_archivo_alterado(self):
        with tempfile.TemporaryDirectory() as tmp:
            almacen = Almacen(Path(tmp), permitir_local=True)
            url = f'http://127.0.0.1:{self.servidor.server_port}/ok.pdf'
            a = descargar_pdf(url, almacen)
            ruta = Path(tmp) / a['ruta']
            self.assertEqual(a['sha256'], hashlib.sha256(self.pdf).hexdigest())
            self.assertEqual(a['paginas'], 1)
            self.assertEqual(a['estado'], 'descargado')
            b = descargar_pdf(url, almacen)
            self.assertEqual(b['http_estado'], 304)
            self.assertEqual(b['descargado_utc'], a['descargado_utc'])
            self.assertEqual(len(list((Path(tmp)/'pdf').glob('*.pdf'))), 1)
            ruta.write_bytes(b'corrupto')
            c = descargar_pdf(url, almacen)
            self.assertEqual(c['http_estado'], 200)
            self.assertEqual(ruta.read_bytes(), self.pdf)

    def test_no_guarda_html_como_pdf_y_registra_404(self):
        with tempfile.TemporaryDirectory() as tmp:
            almacen = Almacen(Path(tmp), permitir_local=True)
            for nombre, estado in [('html.pdf','pdf_invalido'),('404.pdf','error_http')]:
                resultado = descargar_pdf(f'http://127.0.0.1:{self.servidor.server_port}/{nombre}', almacen)
                self.assertEqual(resultado['estado'], estado)
            self.assertEqual(list((Path(tmp)/'pdf').glob('*.pdf')), [])

    def test_corte_durante_lectura_pdf_se_registra_y_limpia_temporal(self):
        with tempfile.TemporaryDirectory() as tmp:
            almacen = Almacen(Path(tmp), permitir_local=True)
            resultado = descargar_pdf(f'http://127.0.0.1:{self.servidor.server_port}/cortado.pdf', almacen)
            self.assertEqual(resultado['estado'], 'error_red')
            self.assertEqual(list((Path(tmp)/'pdf').iterdir()), [])
            self.assertEqual(list((Path(tmp)/'temporales').iterdir()), [])

    def test_corte_en_indice_se_convierte_en_error_de_red_controlado(self):
        with tempfile.TemporaryDirectory() as tmp:
            almacen = Almacen(Path(tmp), permitir_local=True)
            with self.assertRaises(urllib.error.URLError):
                almacen.pagina(f'http://127.0.0.1:{self.servidor.server_port}/cortado.html')


if __name__ == '__main__':
    unittest.main()
