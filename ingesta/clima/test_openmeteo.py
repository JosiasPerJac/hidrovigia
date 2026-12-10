import http.client
import io
import json
import tempfile
import unittest
import urllib.error
import urllib.parse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from shapely import affinity
from shapely.geometry import box

from ingesta.clima import openmeteo as om
from ingesta.comun.archivos import leer_csv, sha256
from ingesta.comun.malla import CODIGOS, fijar_pesos, pesos_area


def provincias_sinteticas():
    """24 provincias cuadradas: 23 continentales de una o dos celdas y Galápagos al oeste."""
    salida = []
    for n, cod in enumerate(CODIGOS):
        if cod == "20":
            geometria = box(-91.0, -0.5, -90.6, -0.25)
        else:
            oeste = -80.0 + 0.25 * (n % 6)
            norte = 0.0 - 0.25 * (n // 6)
            ancho = 0.375 if n == 0 else 0.25
            geometria = box(oeste - 0.125, norte - 0.125 - 0.25, oeste - 0.125 + ancho, norte - 0.125)
        salida.append({"provincia_cod": cod, "provincia": f"P{cod}", "area_km2": None,
                       "geometria": geometria})
    return salida


def respuesta_simulada(url, valor_temp=20.0):
    consulta = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
    lats = [float(x) for x in consulta["latitude"][0].split(",")]
    lons = [float(x) for x in consulta["longitude"][0].split(",")]
    inicio = date.fromisoformat(consulta["start_date"][0])
    fin = date.fromisoformat(consulta["end_date"][0])
    fechas = [(inicio + timedelta(days=i)).isoformat() for i in range((fin - inicio).days + 1)]
    series = []
    for lat, lon in zip(lats, lons):
        series.append({"latitude": lat, "longitude": lon, "elevation": 100.0,
                       "timezone": consulta["timezone"][0],
                       "daily_units": {"time": "iso8601", "temperature_2m_mean": "°C",
                                       "relative_humidity_2m_mean": "%"},
                       "daily": {"time": fechas,
                                 "temperature_2m_mean": [valor_temp + lon / 100] * len(fechas),
                                 "relative_humidity_2m_mean": [80] * len(fechas)}})
    return json.dumps(series if len(series) > 1 else series[0]).encode()


class Respuesta(io.BytesIO):
    def __init__(self, contenido, coste="1.0"):
        super().__init__(contenido)
        self.headers = {"X-RateLimit-Cost": coste}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class PurasTest(unittest.TestCase):
    def test_coste_estimado_reproduce_el_coste_observado(self):
        self.assertAlmostEqual(om.coste_estimado(1, date(2020, 1, 1), date(2026, 12, 2)), 36.114, places=3)
        self.assertEqual(om.coste_estimado(3, date(2026, 11, 25), date(2026, 12, 9)), 3)

    def test_lotes_deterministas_sin_mezclar_zonas(self):
        celdas = [{"id": str(i), "lat": -i, "lon": -80.0, "zona": "continente"} for i in range(12)]
        celdas += [{"id": "g", "lat": -0.5, "lon": -90.5, "zona": "galapagos"}]
        resultado = om.lotes(celdas, tamano=5)
        self.assertEqual([l["lote"] for l in resultado], ["001", "002", "003", "004"])
        self.assertEqual([len(l["celdas"]) for l in resultado], [5, 5, 2, 1])
        self.assertEqual({l["zona"] for l in resultado[:3]}, {"continente"})
        self.assertEqual(resultado[3]["zona"], "galapagos")

    def test_url_desactiva_reescalado_y_fija_modelo_y_zona(self):
        celdas = [{"lat": -0.25, "lon": -78.5}, {"lat": -0.5, "lon": -78.25}]
        url = om.url_consulta(celdas, "galapagos", date(2020, 1, 1), date(2020, 1, 3))
        consulta = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        self.assertEqual(consulta["elevation"], ["nan,nan"])
        self.assertEqual(consulta["models"], ["era5"])
        self.assertEqual(consulta["timezone"], ["Pacific/Galapagos"])
        self.assertEqual(consulta["latitude"], ["-0.25,-0.50"])

    def test_espera_respeta_minuto_y_hora_y_detiene_al_agotar_el_dia(self):
        t0 = datetime(2026, 12, 9, 15, 0, tzinfo=timezone.utc)
        self.assertEqual(om.espera_necesaria([], t0, 400), 0)
        espera = om.espera_necesaria([(t0, 400)], t0 + timedelta(seconds=10), 400)
        self.assertAlmostEqual(espera, 51)
        hora = [(t0 + timedelta(minutes=5 * i), 400) for i in range(11)]
        espera = om.espera_necesaria(hora, t0 + timedelta(minutes=55), 400)
        self.assertAlmostEqual(espera, 5 * 60 + 1)
        dia = [(t0 - timedelta(hours=i + 1), 400) for i in range(15)] + [(t0 - timedelta(hours=14), 2900)]
        with self.assertRaises(om.CuotaAgotada):
            om.espera_necesaria(dia, t0, 400)
        # Lo usado el día UTC anterior no cuenta para hoy.
        ayer = [(t0 - timedelta(days=1), 8900)]
        self.assertEqual(om.espera_necesaria(ayer, t0, 400), 0)

    def test_validacion_rechaza_celda_nulos_unidades_y_fechas(self):
        celdas = [{"id": "a", "lat": -0.25, "lon": -78.5}]
        url = om.url_consulta(celdas, "continente", date(2020, 1, 1), date(2020, 1, 3))
        bueno = json.loads(respuesta_simulada(url))
        series = om.validar_respuesta(json.dumps(bueno), celdas, "continente", date(2020, 1, 1), date(2020, 1, 3))
        self.assertEqual(len(series["a"]["relative_humidity_2m_mean"]), 3)
        casos = {
            "otra celda": lambda r: r.update(latitude=-0.5),
            "nulo": lambda r: r["daily"]["temperature_2m_mean"].__setitem__(1, None),
            "unidad": lambda r: r["daily_units"].update(temperature_2m_mean="°F"),
            "fechas": lambda r: r["daily"]["time"].pop(),
            "zona": lambda r: r.update(timezone="UTC"),
            "rango": lambda r: r["daily"]["relative_humidity_2m_mean"].__setitem__(0, 101),
        }
        for nombre, alterar in casos.items():
            with self.subTest(nombre):
                malo = json.loads(json.dumps(bueno))
                alterar(malo)
                with self.assertRaises(ValueError):
                    om.validar_respuesta(json.dumps(malo), celdas, "continente", date(2020, 1, 1), date(2020, 1, 3))

    def test_429_detiene_sin_reintentar_y_5xx_reintenta(self):
        def rechazo(*args, **kwargs):
            raise urllib.error.HTTPError("u", 429, "x", {}, io.BytesIO(b'{"reason":"Hourly limit"}'))
        with self.assertRaises(om.CuotaAgotada):
            om.descargar_url("http://x", abrir=rechazo, dormir=lambda s: None)
        llamadas = []

        def intermitente(*args, **kwargs):
            llamadas.append(1)
            if len(llamadas) < 3:
                raise urllib.error.HTTPError("u", 502, "x", {}, io.BytesIO(b""))
            return Respuesta(b"[]", coste="2.5")
        self.assertEqual(om.descargar_url("http://x", abrir=intermitente, dormir=lambda s: None), (b"[]", 2.5))
        self.assertEqual(len(llamadas), 3)

    def test_corte_de_respuesta_se_reintenta(self):
        llamadas = []

        class Cortada(Respuesta):
            def read(self, *args):
                raise http.client.IncompleteRead(b"[", 10)

        def abrir(*args, **kwargs):
            llamadas.append(1)
            return Cortada(b"") if len(llamadas) == 1 else Respuesta(b"[]")
        self.assertEqual(om.descargar_url("http://x", abrir=abrir, dormir=lambda s: None), (b"[]", 1.0))
        self.assertEqual(len(llamadas), 2)


class DescargaSimuladaTest(unittest.TestCase):
    def setUp(self):
        self.temporal = tempfile.TemporaryDirectory()
        self.dir = Path(self.temporal.name)
        self.reloj = [datetime(2026, 12, 9, 15, 0, tzinfo=timezone.utc)]
        self.peticiones = []

        self.geografia = provincias_sinteticas

        def preparar(directorio, esperado=None):
            return fijar_pesos(directorio / "celdas_era5.csv", pesos_area(self.geografia(), om.MALLA), esperado)
        self.parche = mock.patch.object(om, "preparar_pesos", preparar)
        self.parche.start()

    def tearDown(self):
        self.parche.stop()
        self.temporal.cleanup()

    def abrir(self, peticion, timeout):
        url = peticion.full_url
        self.peticiones.append(url)
        return Respuesta(respuesta_simulada(url), coste="40")

    def dormir(self, segundos):
        self.reloj[0] += timedelta(seconds=segundos)

    def descargar(self, **opciones):
        return om._descargar(self.dir, abrir=self.abrir, dormir=self.dormir, reloj=lambda: self.reloj[0],
                             **opciones)

    def test_descarga_reanudable_y_tablas_ponderadas(self):
        registro = self.descargar(fin=date(2020, 1, 11))
        self.assertEqual(registro["parametros"]["fin"], "2020-01-11")
        n = len(registro["lotes"])
        self.assertEqual(n, len(self.peticiones))
        # Repetir no vuelve a pedir lotes válidos; un lote alterado se repite.
        self.descargar()
        self.assertEqual(len(self.peticiones), n)
        (self.dir / "respuestas/lote_001.json").write_text("[]")
        self.descargar()
        self.assertEqual(len(self.peticiones), n + 1)
        with self.assertRaises(ValueError):
            self.descargar(fin=date(2020, 1, 12))
        control = om._procesar(self.dir)
        semanal = leer_csv(self.dir / "clima_semanal.csv")
        # 2019-12-29..2020-01-11 son exactamente 2020-SE1 y SE2.
        self.assertEqual({(f["anio"], f["semana_epi"], f["estado"]) for f in semanal},
                         {("2020", "1", "completa"), ("2020", "2", "completa")})
        diario = {(f["provincia_cod"], f["fecha"]): f for f in leer_csv(self.dir / "clima_diario.csv")}
        # La provincia 01 ocupa 1,5 celdas: media ponderada por área de dos longitudes.
        p01 = float(diario[("01", "2020-01-01")]["temp_media"])
        self.assertTrue(20 + (-80.0) / 100 < p01 < 20 + (-79.75) / 100)
        self.assertEqual(diario[("20", "2020-01-01")]["humedad_media"], "80.000")
        self.assertEqual(control["controles"]["provincias"], 24)
        self.assertIn("respuestas/lote_001.json", control["archivos"])
        self.assertEqual(om.validar_control(self.dir)["archivos"], control["archivos"])
        (self.dir / "clima_diario.csv").write_text("alterado")
        with self.assertRaises(ValueError):
            om.validar_control(self.dir)

    def test_pesos_distintos_no_sobrescriben_los_registrados(self):
        self.descargar(fin=date(2020, 1, 11))
        huella = sha256(self.dir / "celdas_era5.csv")
        original = self.geografia
        self.geografia = lambda: [{**p, "geometria": affinity.translate(p["geometria"], 0.01)} for p in original()]
        with self.assertRaisesRegex(ValueError, "no coinciden"):
            self.descargar()
        self.assertEqual(sha256(self.dir / "celdas_era5.csv"), huella)
        self.geografia = original
        om._procesar(self.dir)

    def test_cuenta_peticiones_rechazadas_y_repetidas(self):
        def rechazada(peticion, timeout):
            self.peticiones.append(peticion.full_url)
            return Respuesta(b"[]", coste="400")
        with mock.patch.object(om, "coste_estimado", lambda *a: 400.0):
            for _ in range(2):
                with self.assertRaises(ValueError):
                    om._descargar(self.dir, fin=date(2020, 1, 11), abrir=rechazada, dormir=self.dormir,
                                  reloj=lambda: self.reloj[0])
        registro = json.loads((self.dir / "solicitudes.json").read_text())
        marcas = [datetime.fromisoformat(p["utc"]) for p in registro["peticiones"]]
        self.assertEqual(len(marcas), 2)
        # La segunda petición esperó a que la primera saliera de la ventana de un minuto.
        self.assertGreaterEqual((marcas[1] - marcas[0]).total_seconds(), 60)
        self.assertEqual(registro["lotes"], {})
        # Un lote repetido también cuenta: cada petición queda registrada.
        registro = self.descargar()
        n = len(registro["lotes"])
        (self.dir / "respuestas/lote_001.json").write_text("[]")
        registro = self.descargar()
        self.assertEqual(len(registro["peticiones"]), 2 + n + 1)

    def test_corte_por_defecto_considera_ambas_zonas_horarias(self):
        def abrir(peticion, timeout):
            datos = json.loads(respuesta_simulada(peticion.full_url))
            if datos["timezone"] == "Pacific/Galapagos":
                datos["daily"]["temperature_2m_mean"][-2:] = [None] * 2
            return Respuesta(json.dumps(datos).encode())
        with mock.patch.object(om, "LIMITE_DIA", 1.5):
            with self.assertRaises(om.CuotaAgotada):
                om._descargar(self.dir, abrir=abrir, dormir=self.dormir, reloj=lambda: self.reloj[0])
        registro = json.loads((self.dir / "solicitudes.json").read_text())
        self.assertEqual(registro["parametros"]["fin"], "2026-12-07")
        self.assertEqual(registro["parametros"]["sondeo"]["por_zona"],
                         {"continente": "2026-12-09", "galapagos": "2026-12-07"})
        self.assertEqual(len(registro["peticiones"]), 2)

    def test_detiene_al_agotar_cuota_diaria_y_conserva_lo_descargado(self):
        with mock.patch.object(om, "LIMITE_DIA", 100.0), mock.patch.object(om, "coste_estimado",
                                                                            lambda *a: 40.0):
            with self.assertRaises(om.CuotaAgotada):
                self.descargar(fin=date(2020, 1, 11))
        registro = json.loads((self.dir / "solicitudes.json").read_text())
        self.assertEqual(len(registro["lotes"]), 2)
        self.reloj[0] += timedelta(days=1)
        registro = self.descargar()
        self.assertGreater(len(registro["lotes"]), 2)

    def test_corte_por_defecto_es_el_ultimo_dia_con_ambas_variables(self):
        def abrir(peticion, timeout):
            datos = json.loads(respuesta_simulada(peticion.full_url))
            datos["daily"]["temperature_2m_mean"][-3:] = [None] * 3
            return Respuesta(json.dumps(datos).encode())
        celda = {"id": "a", "lat": -0.25, "lon": -78.5, "zona": "continente"}
        self.assertEqual(om.ultimo_dia_disponible(celda, date(2026, 12, 9), abrir=abrir), date(2026, 12, 6))


if __name__ == "__main__":
    unittest.main()
