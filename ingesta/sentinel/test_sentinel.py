import contextlib
import hashlib
import io
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from ingesta.comun.archivos import escribir_bytes, escribir_csv, guardar_json, leer_csv, leer_json
from ingesta.comun.malla import CODIGOS
from ingesta.sentinel import documentar_corte
from ingesta.sentinel import sentinel as s1


class Calendario(unittest.TestCase):
    def test_semanas_agrupa_por_anio_epidemiologico(self):
        grupos = s1.semanas(date(2019, 12, 1), date(2020, 1, 11))
        self.assertEqual([w["semana_epi"] for w in grupos[2019]], [49, 50, 51, 52])
        self.assertEqual([(w["semana_epi"], w["inicio"], w["fin"]) for w in grupos[2020]],
                         [(1, "2019-12-29", "2020-01-04"), (2, "2020-01-05", "2020-01-11")])
        self.assertEqual(s1.anios_calendario(grupos[2020]), {2019, 2020})
        ecuador = timezone(timedelta(hours=-5))
        self.assertEqual(grupos[2020][0]["inicio_ms"],
                         int(datetime(2019, 12, 29, tzinfo=ecuador).timestamp() * 1000))
        self.assertEqual(grupos[2020][0]["fin_ms"], int(datetime(2020, 1, 5, tzinfo=ecuador).timestamp() * 1000))

    def test_semana_incompleta_al_final_se_excluye(self):
        self.assertEqual([w["semana_epi"] for w in s1.semanas(date(2019, 12, 1), date(2019, 12, 20))[2019]],
                         [49, 50])

    def test_fin_es_el_sabado_de_la_ultima_semana_ingerida(self):
        self.assertEqual(s1.fijar_fin(date(2026, 12, 8), date(2026, 12, 9)), date(2026, 12, 5))
        self.assertEqual(s1.fijar_fin(date(2026, 12, 8), date(2026, 12, 8)), date(2026, 11, 28))
        self.assertEqual(s1.fijar_fin(date(2026, 12, 4), date(2026, 12, 20)), date(2026, 11, 28))


class Plan(unittest.TestCase):
    def test_referencia_del_anio_previo_mas_reciente_con_minimo(self):
        conteos = {(47, "A", 2021): 120, (47, "A", 2025): 67, (47, "A", 2026): 155,
                   (121, "A", 2025): 16, (121, "A", 2026): 43, (48, "A", 2026): 4,
                   (18, "A", 2024): 135, (18, "A", 2025): 284, (18, "A", 2026): 9}
        claves, referencias = s1.plan_referencias(conteos, {2025, 2026})
        self.assertEqual(claves, {"18_A_2025": 2024, "18_A_2026": 2025, "47_A_2025": 2021, "47_A_2026": 2025,
                                  "121_A_2025": None, "121_A_2026": 2025, "48_A_2026": None})
        self.assertEqual(referencias, {(18, "A", 2024): 135, (18, "A", 2025): 284, (47, "A", 2021): 120,
                                       (47, "A", 2025): 67, (121, "A", 2025): 16})

    def test_salta_los_anios_con_pocas_imagenes(self):
        claves, _ = s1.plan_referencias({(47, "A", 2021): 120, (47, "A", 2025): 5, (47, "A", 2026): 10}, {2026})
        self.assertEqual(claves, {"47_A_2026": 2021})

    def test_referencias_de_unos_anios(self):
        claves = {"18_A_2023": 2022, "47_A_2023": None, "18_A_2024": 2023, "40_D_2022": 2021}
        self.assertEqual(s1.referencias_de(claves, {2023}), [(18, "A", 2022)])
        self.assertEqual(s1.nombre_referencia(18, "A", 2022), "referencias/vh_o018_A_2022")

    def test_accion_segun_asset_y_tarea(self):
        self.assertEqual(s1.accion(True, None), "listo")
        self.assertEqual(s1.accion(False, None), "lanzar")
        self.assertEqual(s1.accion(False, {"estado": "PENDING"}), "esperar")
        self.assertEqual(s1.accion(False, {"estado": "RUNNING"}), "esperar")
        self.assertEqual(s1.accion(False, {"estado": "FAILED"}), "lanzar")
        # Una tarea terminada cuyo asset ya no existe se vuelve a lanzar.
        self.assertEqual(s1.accion(False, {"estado": "SUCCEEDED"}), "lanzar")

    def test_proyeccion_de_costos(self):
        estado = {"plan": {"referencias": [{"nombre": "referencias/a", "imagenes": 100},
                                           {"nombre": "referencias/b", "imagenes": 300}],
                           "imagenes_por_anio": {"2023": 1000, "2024": 3000}},
                  "tareas": {"referencias/a": {"estado": "SUCCEEDED", "eecu_s": 500.0},
                             "referencias/b": {"estado": "RUNNING", "eecu_s": None},
                             "agua_2023": {"estado": "SUCCEEDED", "eecu_s": 20000.0},
                             "provincias": {"estado": "SUCCEEDED", "eecu_s": 36.0}},
                  "historial": [{"nombre": "agua_2023", "estado": "FAILED", "eecu_s": 3600.0}]}
        costos = s1.resumen_costos(estado)
        # Lo consumido incluye la tarea fallida; la proyección usa solo las terminadas.
        self.assertAlmostEqual(costos["medido_eecu_h"], (20536 + 3600) / 3600)
        self.assertEqual(costos["referencias_eecu_s_por_imagen"], 5.0)
        self.assertEqual(costos["tablas_eecu_s_por_imagen"], 20.0)
        self.assertAlmostEqual(costos["proyeccion_total_eecu_h"], (5 * 400 + 20 * 4000) / 3600)


class Imputacion(unittest.TestCase):
    @staticmethod
    def fila(semana, observada, agua):
        return {"anio": 2023, "semana_epi": semana, "area_km2": 100.0, "area_observada_km2": observada,
                "area_agua_km2": agua}

    def test_repite_el_ultimo_valor_observado_y_lo_marca(self):
        filas = s1.imputar([self.fila(1, 30, 1), self.fila(2, 80, 2), self.fila(3, 20, 5),
                            self.fila(4, 0, 0), self.fila(5, 50, 1)])
        self.assertEqual([f["estado"] for f in filas],
                         ["sin_observacion", "observada", "imputada", "imputada", "observada"])
        self.assertIsNone(filas[0]["pct_agua"])
        self.assertIsNone(filas[0]["agua_imputada"])
        self.assertAlmostEqual(filas[0]["pct_agua_observado"], 100 / 30)
        self.assertEqual(filas[1]["pct_agua"], 2.5)
        self.assertEqual([filas[2][c] for c in ("pct_agua", "agua_imputada", "semana_origen",
                                                "semanas_desde_observacion", "pct_agua_observado")],
                         [2.5, True, "2023-SE02", 1, 25.0])
        self.assertIsNone(filas[3]["pct_agua_observado"])
        self.assertEqual(filas[3]["semanas_desde_observacion"], 2)
        self.assertEqual((filas[4]["pct_agua"], filas[4]["agua_imputada"], filas[4]["cobertura_pct"]),
                         (2.0, False, 50.0))


def fila_ee(cod, semana, agua=0.0, observada=100e6, total=100e6):
    return {"provincia_cod": cod, "anio": semana["anio"], "semana_epi": semana["semana_epi"],
            "inicio": semana["inicio"], "fin": semana["fin"], "agua_m2": agua, "observada_m2": observada,
            "total_m2": total, "n_imagenes": 3, "n_sin_referencia": 0, "metodo": s1.METODO}


class Procesamiento(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        raiz = Path(self.tmp.name)
        self.dir, self.geo = raiz / "sentinel", raiz / "geo"
        escribir_csv(self.geo / "catalogo_provincias.csv", ["provincia_cod", "provincia", "area_km2"],
                     [{"provincia_cod": c, "provincia": f"P{c}", "area_km2": 99.5} for c in CODIGOS])
        contenido = b'{"type":"FeatureCollection","features":[]}\n'
        escribir_bytes(self.dir / "provincias_simplificadas.geojson", contenido)
        self.grupos = s1.semanas(date(2019, 12, 1), date(2020, 1, 11))
        guardar_json(self.dir / "estado.json", {
            "metodo": s1.METODO, "parametros": s1.PARAMETROS,
            "periodo": {"inicio": "2019-12-01", "fin": "2020-01-11"},
            "corte": {"fijado_utc": "2026-12-09T20:00:00+00:00", "ultima_adquisicion_local": "2020-01-14",
                      "retraso_dias": 4},
            "provincias": {"sha256": hashlib.sha256(contenido).hexdigest(), "zonas": {}},
            "plan": {"claves": {}, "imagenes_sin_referencia": {}, "imagenes_por_anio": {"2019": 10, "2020": 6},
                     "conteos": {}, "referencias": [{"orbita": 18, "pasada": "A", "anio_referencia": 2018,
                                                     "imagenes": 140, "nombre": "referencias/vh_o018_A_2018"}]},
            "tareas": {"referencias/vh_o018_A_2018": {"estado": "SUCCEEDED", "eecu_s": 700.0}}})
        for anio, lista in self.grupos.items():
            filas = [fila_ee(c, s) for c in CODIGOS for s in lista]
            for fila in filas:
                if fila["provincia_cod"] == "09":
                    fila["observada_m2"] = {49: 20e6, 50: 80e6, 51: 30e6, 52: 30e6, 1: 60e6, 2: 10e6}[fila["semana_epi"]]
                    fila["agua_m2"] = {49: 1e6, 50: 4e6}.get(fila["semana_epi"], 0.0)
                if fila["provincia_cod"] == "12" and (fila["anio"], fila["semana_epi"]) == (2020, 1):
                    fila["agua_m2"] = 1e6
            self.escribir_resultado(anio, filas)

    def tearDown(self):
        self.tmp.cleanup()

    def escribir_resultado(self, anio, filas):
        guardar_json(self.dir / "resultados" / f"agua_{anio}.json",
                     {"asset": f"hidrovigia/agua_{anio}", "actualizado": "t", "descargado_utc": "t", "filas": filas})

    def test_tabla_semanal_con_imputacion_y_control(self):
        with contextlib.redirect_stdout(io.StringIO()):
            control = s1._procesar(self.dir, geo=self.geo)
        filas = leer_csv(self.dir / "agua_semanal.csv")
        self.assertEqual(len(filas), 24 * 6)
        self.assertEqual(list(filas[0]), s1.CAMPOS)
        guayas = [f for f in filas if f["provincia_cod"] == "09"]
        self.assertEqual([f["estado"] for f in guayas],
                         ["sin_observacion", "observada", "imputada", "imputada", "observada", "imputada"])
        self.assertEqual([f["pct_agua"] for f in guayas], ["", "5.0000", "5.0000", "5.0000", "0.0000", "0.0000"])
        self.assertEqual([f["agua_imputada"] for f in guayas], ["", "false", "true", "true", "false", "true"])
        self.assertEqual(guayas[3]["semana_origen"], "2019-SE50")
        self.assertEqual(guayas[3]["semanas_desde_observacion"], "2")
        self.assertEqual(guayas[0]["pct_agua_observado"], "5.0000")
        self.assertEqual(guayas[0]["area_km2"], "100.000")
        self.assertEqual(control["controles"]["estados_por_anio"]["2020"],
                         {"imputada": 1, "observada": 47})
        self.assertEqual(control["periodo"]["ultima_semana_completa"], {"anio": 2020, "semana_epi": 2})
        self.assertEqual(sorted(control["archivos"]),
                         ["agua_semanal.csv", "provincias_simplificadas.geojson", "referencias.csv",
                          "resultados/agua_2019.json", "resultados/agua_2020.json"])
        self.assertAlmostEqual(control["controles"]["diferencia_area_relativa"]["01"], 0.00503, places=5)
        self.assertEqual(leer_csv(self.dir / "referencias.csv")[0]["eecu_s"], "700.0")
        self.assertIn("Copernicus Sentinel (2018–2020)", control["fuente"]["atribucion"])
        s1.validar_control(self.dir)
        with (self.dir / "agua_semanal.csv").open("a") as salida:
            salida.write("x\n")
        with self.assertRaisesRegex(ValueError, "cambió"):
            s1.validar_control(self.dir)

    def test_documento_de_corte_resume_cobertura_y_provincias(self):
        with contextlib.redirect_stdout(io.StringIO()):
            s1._procesar(self.dir, geo=self.geo)
        texto = documentar_corte.generar(self.dir)
        self.assertIn("Corte fijado (UTC): **2026-12-09T20:00:00+00:00**", texto)
        self.assertIn("Última semana completa: **2020-SE02**", texto)
        self.assertIn("Provincia-semanas con imágenes excluidas por falta de referencia: ninguna.", texto)
        self.assertIn("- Atribución: contiene datos modificados de Copernicus Sentinel (2018–2020)", texto)
        self.assertIn("| 2019 | 4 | 93 | 2 | 1 | 3,0 |", texto)
        self.assertIn("| 2020 | 2 | 47 | 1 | 0 | 3,0 |", texto)
        self.assertIn("| 09 | P09 | 5,00 | 5,00 | 5,00 | 2019-SE50 | 3 | 2 |", texto)
        self.assertIn("| 01 | P01 | 0,00 | 0,00 | 0,00 | — | 0 | 0 |", texto)
        self.assertIn("## Limitaciones", texto)
        self.assertIn("python -m ingesta.sentinel.documentar_corte", texto)
        with (self.dir / "agua_semanal.csv").open("a") as salida:
            salida.write("x\n")
        with self.assertRaisesRegex(ValueError, "cambió"):
            documentar_corte.generar(self.dir)

    def test_documento_tolera_provincia_sin_valores(self):
        filas = [{"provincia_cod": "05", "provincia": "P05", "anio": "2019", "semana_epi": str(s),
                  "pct_agua": "", "agua_imputada": "", "semanas_desde_observacion": "", "estado": "sin_observacion",
                  "n_imagenes": "0", "n_imagenes_sin_referencia": "0"} for s in (49, 50)]
        self.assertIn("| 05 | P05 | — | — | — | — | 0 | 0 |", documentar_corte.resumen_provincial(filas))
        self.assertEqual(documentar_corte.excluidas(filas), "ninguna")
        filas[1]["n_imagenes_sin_referencia"] = "3"
        self.assertEqual(documentar_corte.excluidas(filas), "1 (hasta 3 imágenes en una provincia-semana)")

    def test_anio_sin_ninguna_deteccion_de_agua_se_rechaza(self):
        filas = [fila_ee(c, s) for c in CODIGOS for s in self.grupos[2020]]
        self.escribir_resultado(2020, filas)
        with self.assertRaisesRegex(ValueError, "2020 ninguna semana tiene agua"):
            s1._procesar(self.dir, geo=self.geo)

    def test_area_observada_sin_imagenes_se_rechaza(self):
        filas = [fila_ee(c, s) for c in CODIGOS for s in self.grupos[2020]]
        filas[3]["n_imagenes"] = 0
        self.escribir_resultado(2020, filas)
        with self.assertRaisesRegex(ValueError, "sin imágenes"):
            s1._procesar(self.dir, geo=self.geo)

    def test_tabla_incompleta_se_rechaza(self):
        lista = self.grupos[2020]
        self.escribir_resultado(2020, [fila_ee(c, s) for c in CODIGOS for s in lista][1:])
        with self.assertRaisesRegex(ValueError, "todas las provincias"):
            s1._procesar(self.dir, geo=self.geo)

    def test_tabla_de_otro_metodo_se_rechaza(self):
        filas = [fila_ee(c, s) for c in CODIGOS for s in self.grupos[2020]]
        filas[5]["metodo"] = "otro"
        self.escribir_resultado(2020, filas)
        with self.assertRaisesRegex(ValueError, "otro método"):
            s1._procesar(self.dir, geo=self.geo)

    def test_agua_mayor_que_lo_observado_se_rechaza(self):
        filas = [fila_ee(c, s) for c in CODIGOS for s in self.grupos[2020]]
        filas[0]["agua_m2"] = 200e6
        self.escribir_resultado(2020, filas)
        with self.assertRaisesRegex(ValueError, "incoherentes"):
            s1._procesar(self.dir, geo=self.geo)

    def test_area_muy_distinta_del_catalogo_se_rechaza(self):
        filas = [fila_ee(c, s, observada=50e6, total=110e6) for c in CODIGOS for s in self.grupos[2020]]
        self.escribir_resultado(2020, filas)
        with self.assertRaisesRegex(ValueError, "cambia entre semanas|difiere"):
            s1._procesar(self.dir, geo=self.geo)

    def test_periodo_sin_ninguna_deteccion_de_agua_se_rechaza(self):
        for anio, lista in self.grupos.items():
            self.escribir_resultado(anio, [fila_ee(c, s) for c in CODIGOS for s in lista])
        with self.assertRaisesRegex(ValueError, "ninguna semana tiene agua"):
            s1._procesar(self.dir, geo=self.geo)

    def test_estado_de_otro_metodo_se_rechaza(self):
        estado = leer_json(self.dir / "estado.json")
        estado["metodo"] = "otro"
        guardar_json(self.dir / "estado.json", estado)
        with self.assertRaisesRegex(ValueError, "otro método"):
            s1._procesar(self.dir, geo=self.geo)

    def test_descarga_normaliza_enteros_y_no_repite_tablas_sin_cambios(self):
        tablas = {}
        for anio, lista in self.grupos.items():
            filas = [fila_ee(c, s) for c in CODIGOS for s in lista]
            for fila in filas:
                fila.update(anio=float(fila["anio"]), semana_epi=float(fila["semana_epi"]), n_imagenes=3.0)
            tablas[f"agua_{anio}"] = filas
        ctx = CtxFalso(tablas=tablas)
        with contextlib.redirect_stdout(io.StringIO()):
            s1._descargar(self.dir, ctx=ctx)
            datos = leer_json(self.dir / "resultados" / "agua_2020.json")
            self.assertEqual(datos["actualizado"], "2026-12-09T20:00:00Z")
            self.assertEqual(datos["filas"][0]["anio"], 2020)
            self.assertIsInstance(datos["filas"][0]["n_imagenes"], int)
            self.assertEqual(ctx.lecturas, 2)
            s1._descargar(self.dir, ctx=ctx)
        self.assertEqual(ctx.lecturas, 2)

    def test_descarga_invalida_retira_la_copia_anterior(self):
        tablas = {f"agua_{anio}": [fila_ee(c, s) for c in CODIGOS for s in lista]
                  for anio, lista in self.grupos.items()}
        tablas["agua_2020"] = tablas["agua_2020"][1:]
        ruta = self.dir / "resultados" / "agua_2020.json"
        self.assertTrue(ruta.is_file())
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "todas las provincias"):
            s1._descargar(self.dir, ctx=CtxFalso(tablas=tablas))
        self.assertFalse(ruta.exists())

    def test_descarga_sin_tabla_exportada_falla(self):
        with self.assertRaisesRegex(ValueError, "completar exportar"):
            s1._descargar(self.dir, ctx=CtxFalso(tablas={}))


class Grabador:
    """Imita la API de Earth Engine y anota cada llamada como (método, args, kwargs)."""

    def __init__(self, registro, ruta="ee"):
        self.registro, self.ruta = registro, ruta

    def __getattr__(self, nombre):
        return Grabador(self.registro, f"{self.ruta}.{nombre}")

    def __call__(self, *args, **kwargs):
        self.registro.append((self.ruta.rsplit(".", 1)[-1], args, kwargs))
        return Grabador(self.registro, "resultado")


class Mascaras(unittest.TestCase):
    def test_mascara_apta_amplia_la_huella_al_rellenar(self):
        # La huella del DEM de HydroSHEDS deja fuera a Ecuador: con la huella original
        # el relleno queda enmascarado y anula toda detección de agua.
        registro = []
        s1.mascara_apta(Grabador(registro))
        rellenos = [(args, kwargs) for nombre, args, kwargs in registro if nombre == "unmask"]
        self.assertEqual(rellenos, [((0, False), {}), ((0, False), {})])
        self.assertIn(("Image", (s1.DEM,), {}), registro)
        self.assertIn(("Image", (s1.AGUA_JRC,), {}), registro)


class Tarea:
    def __init__(self, ident, lanzadas):
        self.id = ident
        self.lanzadas = lanzadas

    def start(self):
        self.lanzadas.append(self.id)


class CtxFalso:
    """Earth Engine simulado: assets existentes, operaciones y lecturas de tablas."""

    def __init__(self, tablas=None, existentes=None, sha=""):
        self.tablas = tablas or {}
        self.existentes = set(existentes or ()) | set(self.tablas)
        self.operaciones = {}
        self.lecturas = 0
        self.sha = sha
        self.ee = mock.Mock()
        self.ee.FeatureCollection.side_effect = self._coleccion

    def ruta(self, nombre):
        return f"proyecto/{nombre}"

    def asset(self, nombre):
        if nombre not in self.existentes:
            return None
        return {"updateTime": "2026-12-09T20:00:00Z", "properties": {"metodo": s1.METODO}}

    def propiedades_tabla(self, nombre, campos):
        valores = {"metodo": s1.METODO, "fuente_sha256": self.sha}
        return {c: valores[c] for c in campos}

    def operacion(self, ident):
        estado, eecu = self.operaciones[ident]
        return {"metadata": {"state": estado, "batchEecuUsageSeconds": eecu}}

    def _coleccion(self, ruta):
        self.lecturas += 1
        consulta = mock.Mock()
        consulta.getInfo.return_value = {"features": [{"properties": dict(p)}
                                                      for p in self.tablas[ruta.split("/", 1)[1]]]}
        return consulta


class Exportacion(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        guardar_json(self.dir / "estado.json", {
            "metodo": s1.METODO, "parametros": s1.PARAMETROS,
            "periodo": {"inicio": "2022-01-02", "fin": "2022-12-31"}, "corte": {},
            "provincias": {"sha256": "abc", "zonas": {}},
            "plan": {"claves": {"18_A_2022": 2021, "40_D_2022": 2021, "47_A_2022": None},
                     "imagenes_sin_referencia": {"47_A_2022": 3}, "imagenes_por_anio": {"2022": 1000},
                     "conteos": {},
                     "referencias": [{"orbita": 18, "pasada": "A", "anio_referencia": 2021, "imagenes": 100,
                                      "nombre": "referencias/vh_o018_A_2021"},
                                     {"orbita": 40, "pasada": "D", "anio_referencia": 2021, "imagenes": 100,
                                      "nombre": "referencias/vh_o040_D_2021"}]},
            "tareas": {"provincias": {"id": "prov", "estado": "SUCCEEDED", "eecu_s": 10.0, "cerrada": True}}})
        self.ctx = CtxFalso(existentes={"provincias"}, sha="abc")
        self.lanzadas = []

    def tearDown(self):
        self.tmp.cleanup()

    def tareas_falsas(self):
        return (mock.patch.object(s1, "tarea_referencia",
                                  side_effect=lambda ctx, o, p, a, z: Tarea(f"ref{o}", self.lanzadas)),
                mock.patch.object(s1, "tarea_tabla",
                                  side_effect=lambda ctx, anio, lista, claves, z: Tarea(f"tabla{anio}", self.lanzadas)))

    def test_lanza_la_tabla_cuando_sus_referencias_terminan(self):
        nombres = {"ref18": "referencias/vh_o018_A_2021", "ref40": "referencias/vh_o040_D_2021",
                   "tabla2022": "agua_2022"}

        def dormir(_):
            for ident in self.lanzadas:
                self.ctx.operaciones[ident] = ("SUCCEEDED", 500.0 if ident.startswith("ref") else 20000.0)
                self.ctx.existentes.add(nombres[ident])

        a, b = self.tareas_falsas()
        salida = io.StringIO()
        with a, b, contextlib.redirect_stdout(salida):
            estado = s1._exportar(self.dir, esperar=True, ctx=self.ctx, dormir=dormir)
        self.assertEqual(self.lanzadas, ["ref18", "ref40", "tabla2022"])
        self.assertEqual({n: t["estado"] for n, t in estado["tareas"].items()},
                         {"provincias": "SUCCEEDED", "referencias/vh_o018_A_2021": "SUCCEEDED",
                          "referencias/vh_o040_D_2021": "SUCCEEDED", "agua_2022": "SUCCEEDED"})
        self.assertEqual(leer_json(self.dir / "estado.json")["tareas"], estado["tareas"])
        self.assertIn("proyección para todo el periodo 5.8 EECU-h", salida.getvalue())

    def test_sin_esperar_solo_lanza_lo_que_esta_listo(self):
        a, b = self.tareas_falsas()
        with a, b, contextlib.redirect_stdout(io.StringIO()):
            s1._exportar(self.dir, ctx=self.ctx)
            self.assertEqual(self.lanzadas, ["ref18", "ref40"])
            self.ctx.operaciones.update({"ref18": ("RUNNING", None), "ref40": ("RUNNING", None)})
            s1._exportar(self.dir, ctx=self.ctx)
        self.assertEqual(self.lanzadas, ["ref18", "ref40"])

    def test_tarea_fallida_detiene_la_espera(self):
        def dormir(_):
            for ident in self.lanzadas:
                self.ctx.operaciones[ident] = ("FAILED", 1.0)

        a, b = self.tareas_falsas()
        with a, b, contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(ValueError, "fallidas"):
                s1._exportar(self.dir, esperar=True, ctx=self.ctx, dormir=dormir)
        self.assertEqual(leer_json(self.dir / "estado.json")["tareas"]["referencias/vh_o018_A_2021"]["estado"],
                         "FAILED")

    def test_estado_se_guarda_tras_cada_lanzamiento(self):
        original = self.ctx.asset

        def asset(nombre):
            if nombre == "referencias/vh_o040_D_2021":
                raise RuntimeError("HTTP 503")
            return original(nombre)

        self.ctx.asset = asset
        a, b = self.tareas_falsas()
        with a, b, contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(RuntimeError, "503"):
            s1._exportar(self.dir, ctx=self.ctx)
        self.assertEqual(self.lanzadas, ["ref18"])
        self.assertEqual(leer_json(self.dir / "estado.json")["tareas"]["referencias/vh_o018_A_2021"]["id"], "ref18")

    def test_tarea_fallida_antes_no_se_relanza_sin_pedirlo(self):
        estado = leer_json(self.dir / "estado.json")
        estado["tareas"]["referencias/vh_o018_A_2021"] = {"id": "vieja", "estado": "CANCELLED", "eecu_s": 90.0,
                                                          "cerrada": True, "error": "cancelada a mano"}
        guardar_json(self.dir / "estado.json", estado)
        a, b = self.tareas_falsas()
        with a, b, contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(ValueError, "CANCELLED.*cancelada a mano.*--relanzar"):
                s1._exportar(self.dir, ctx=self.ctx)
        self.assertEqual(self.lanzadas, [])

    def test_relanza_una_tarea_fallida_antes_y_conserva_su_historial(self):
        estado = leer_json(self.dir / "estado.json")
        estado["tareas"]["referencias/vh_o018_A_2021"] = {"id": "vieja", "estado": "FAILED", "eecu_s": 90.0,
                                                          "cerrada": True, "error": "x"}
        guardar_json(self.dir / "estado.json", estado)
        a, b = self.tareas_falsas()
        with a, b, contextlib.redirect_stdout(io.StringIO()):
            estado = s1._exportar(self.dir, ctx=self.ctx, relanzar=True)
        self.assertEqual(self.lanzadas, ["ref18", "ref40"])
        self.assertEqual(estado["tareas"]["referencias/vh_o018_A_2021"]["id"], "ref18")
        self.assertEqual(estado["historial"], [{"nombre": "referencias/vh_o018_A_2021", "id": "vieja",
                                                "estado": "FAILED", "eecu_s": 90.0, "cerrada": True,
                                                "error": "x"}])
        self.assertAlmostEqual(s1.resumen_costos(estado)["medido_eecu_h"], 100 / 3600)

    def test_anio_fuera_del_periodo_se_rechaza(self):
        with self.assertRaisesRegex(ValueError, "fuera del periodo"):
            s1._exportar(self.dir, anios=[2030], ctx=self.ctx)


if __name__ == "__main__":
    unittest.main()
