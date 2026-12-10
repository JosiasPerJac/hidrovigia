import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

from shapely.geometry import box, mapping

from ingesta.comun.archivos import escribir_csv
from ingesta.comun.malla import (CODIGOS, Malla, area_km2, cargar_provincias, media_ponderada,
                                 pesos_area)
from ingesta.comun.semanas import agregar, semana, ultima_semana_completa


MALLA = Malla(oeste=-180.0, norte=60.0, paso=0.05, columnas=7200, filas=2400)


class MallaTest(unittest.TestCase):
    def test_pesos_parciales_suman_el_area_y_excluyen_bordes_tangentes(self):
        # Caja de 1,5 × 1 píxeles: dos celdas con área; las vecinas solo tangentes quedan fuera.
        provincia = {"provincia_cod": "09", "provincia": "X", "area_km2": None,
                     "geometria": box(-80.0, -1.05, -79.925, -1.0)}
        pesos = pesos_area([provincia], MALLA)
        self.assertEqual(sorted((p["fila"], p["columna"]) for p in pesos), [(1220, 2000), (1220, 2001)])
        areas = sorted(p["area_km2"] for p in pesos)
        self.assertAlmostEqual(areas[1] / areas[0], 2.0, places=3)
        total = area_km2(provincia["geometria"])
        self.assertAlmostEqual(sum(areas), total, delta=total * 1e-6)
        self.assertEqual(pesos[0]["zona"], "continente")

    def test_rechaza_area_que_no_coincide_con_el_catalogo(self):
        provincia = {"provincia_cod": "20", "provincia": "G", "area_km2": 1.0,
                     "geometria": box(-90.5, -0.6, -90.4, -0.5)}
        with self.assertRaisesRegex(ValueError, "suman"):
            pesos_area([provincia], MALLA)

    def test_media_ponderada_ignora_celdas_sin_dato_e_informa_fraccion(self):
        self.assertEqual(media_ponderada([1, 3], [10.0, 20.0]), (17.5, 1.0))
        self.assertEqual(media_ponderada([1, 3], [10.0, None]), (10.0, 0.25))
        self.assertEqual(media_ponderada([1, 3], [None, float("nan")]), (None, 0.0))

    def test_cargar_provincias_contrasta_codigos_y_nombres(self):
        with tempfile.TemporaryDirectory() as temporal:
            raiz = Path(temporal)
            filas = [{"provincia_cod": c, "provincia": f"P{c}", "area_km2": "1", "poblacion": "1",
                      "densidad_pob": "1"} for c in CODIGOS]
            escribir_csv(raiz / "cat.csv", list(filas[0]), filas)
            entidades = [{"type": "Feature", "properties": {"provincia_cod": c, "provincia": f"P{c}"},
                          "geometry": mapping(box(i, 0, i + 1, 1))} for i, c in enumerate(CODIGOS)]
            (raiz / "geo.json").write_text(json.dumps({"type": "FeatureCollection", "features": entidades}))
            self.assertEqual(len(cargar_provincias(raiz / "geo.json", raiz / "cat.csv")), 24)
            entidades[3]["properties"]["provincia"] = "OTRA"
            (raiz / "geo.json").write_text(json.dumps({"type": "FeatureCollection", "features": entidades}))
            with self.assertRaisesRegex(ValueError, "no coincide"):
                cargar_provincias(raiz / "geo.json", raiz / "cat.csv")
            (raiz / "geo.json").write_text(json.dumps({"type": "FeatureCollection", "features": entidades[:-1]}))
            with self.assertRaises(ValueError):
                cargar_provincias(raiz / "geo.json", raiz / "cat.csv")


class SemanasTest(unittest.TestCase):
    def test_calendario_cdc_con_semana_53(self):
        self.assertEqual(semana(date(2019, 12, 29)), (2020, 1))
        self.assertEqual(semana(date(2021, 1, 2)), (2020, 53))
        self.assertEqual(semana(date(2026, 4, 5)), (2026, 14))
        self.assertEqual(ultima_semana_completa(date(2026, 10, 31)), (2026, 43))
        self.assertEqual(ultima_semana_completa(date(2026, 12, 2)), (2026, 47))

    def test_suma_y_media_solo_con_siete_dias_validos(self):
        inicio, fin = date(2020, 12, 27), date(2021, 1, 13)  # SE53 completa, SE1 completa, SE2 parcial
        serie = {}
        for n in range((fin - inicio).days + 1):
            dia = date.fromordinal(inicio.toordinal() + n)
            serie[dia] = {"lluvia_mm": float(n), "temp_media": 20.0 + n}
        serie[date(2021, 1, 5)]["lluvia_mm"] = None
        filas = agregar({"09": serie}, {"lluvia_mm": "suma", "temp_media": "media"}, inicio, fin)
        por_semana = {(f["anio"], f["semana_epi"]): f for f in filas}
        self.assertEqual(list(por_semana), [(2020, 53), (2021, 1), (2021, 2)])
        se53 = por_semana[(2020, 53)]
        self.assertEqual((se53["fecha_inicio"], se53["fecha_fin"]), ("2020-12-27", "2021-01-02"))
        self.assertEqual(se53["lluvia_mm"], sum(range(7)))
        self.assertEqual(se53["temp_media"], 23.0)
        # Un día sin dato invalida toda la semana; no se rellena con cero.
        self.assertEqual(por_semana[(2021, 1)]["dias_con_dato"], 6)
        self.assertIsNone(por_semana[(2021, 1)]["lluvia_mm"])
        self.assertEqual(por_semana[(2021, 1)]["estado"], "incompleta")
        self.assertEqual(por_semana[(2021, 2)]["dias_con_dato"], 4)
        self.assertIsNone(por_semana[(2021, 2)]["temp_media"])

    def test_dias_fuera_del_periodo_no_cuentan(self):
        inicio, fin = date(2020, 1, 1), date(2020, 1, 4)  # miércoles a sábado de 2020-SE1
        serie = {date(2019, 12, 29 + n) if n < 3 else date(2020, 1, n - 2): {"x": 1.0} for n in range(7)}
        filas = agregar({"01": serie}, {"x": "suma"}, inicio, fin)
        self.assertEqual(filas[0]["dias_con_dato"], 4)
        self.assertEqual(filas[0]["estado"], "incompleta")


if __name__ == "__main__":
    unittest.main()
