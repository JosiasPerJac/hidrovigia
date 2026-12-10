import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from ingesta.chirps import chirps as ch
from ingesta.chirps import test_chirps as tch
from ingesta.clima import openmeteo as om
from ingesta.clima import test_openmeteo as tom
from ingesta.comun import documentar_corte_clima as doc
from ingesta.comun.malla import fijar_pesos, pesos_area


def preparador(provincias, malla, nombre):
    def preparar(directorio, esperado=None):
        return fijar_pesos(directorio / nombre, pesos_area(provincias(), malla), esperado)
    return preparar


class FormatoTest(unittest.TestCase):
    def test_numeros_en_formato_espanol(self):
        self.assertEqual(doc.entero(15619.886), "15 620")
        self.assertEqual(doc.entero(980), "980")
        self.assertEqual(doc.decimal_es(0.99928, 4), "0,9993")

    def test_resumen_de_filas_con_bytes_de_mas(self):
        self.assertEqual(doc.resumen_excesos({}), "ninguna")
        self.assertEqual(doc.resumen_excesos({"2025-08-16": {"1284": 50, "1285": 41}, "2025-08-14": {"1288": 30}}),
                         "3 filas en 2 días (2025-08-14, 2025-08-16), de 30 a 50 bytes; se recortaron a su "
                         "longitud esperada")


class DocumentoTest(unittest.TestCase):
    def test_resume_cortes_cobertura_y_dias_sin_archivo(self):
        with tempfile.TemporaryDirectory() as temporal:
            raiz = Path(temporal)
            clima, lluvia = raiz / "clima", raiz / "chirps"
            clima.mkdir()
            lluvia.mkdir()
            reloj = [datetime(2026, 12, 9, 15, tzinfo=timezone.utc)]
            with mock.patch.object(om, "preparar_pesos",
                                   preparador(tom.provincias_sinteticas, om.MALLA, "celdas_era5.csv")):
                om._descargar(clima, fin=date(2020, 1, 8),
                              abrir=lambda p, timeout: tom.Respuesta(tom.respuesta_simulada(p.full_url)),
                              dormir=lambda s: reloj.__setitem__(0, reloj[0] + timedelta(seconds=s)),
                              reloj=lambda: reloj[0])
                om._procesar(clima)
            fechas = [date(2019, 12, 1) + timedelta(days=i) for i in range(14)]
            servidor = tch.Servidor({ch.url_dia(f): (tch.tiff_sintetico(), '"e"') for f in fechas if f.day != 10},
                                    {f"{ch.BASE}/2019/": "".join(ch.nombre_archivo(f) for f in fechas if f.day != 10)})
            with mock.patch.object(ch, "preparar_pesos",
                                   preparador(tch.provincias_sinteticas, ch.MALLA, "pesos_pixeles.csv")):
                ch._descargar(lluvia, fin=date(2019, 12, 14), cliente=tch.cliente(servidor))
                ch._procesar(lluvia)
            texto = doc.generar(clima, lluvia)
            self.assertIn("último día con ambas variables: **2020-01-08**", texto)
            self.assertIn("Última semana completa: **2020-SE01**", texto)
            self.assertIn("| 2020 | 2 | 1 | SE02 |", texto)
            self.assertIn("sin archivo publicado: 2019-12-10", texto)
            self.assertIn("| 2019 | 2 | 1 | SE50 |", texto)
            self.assertIn("(provincia 01)", texto)
            self.assertRegex(texto, r"con dato: \d,\d{4} \(provincia")
            self.assertRegex(texto, r"coste informado por la API: \d+ llamadas")
            self.assertIn("Filas de GeoTIFF con bytes de más tras descomprimir: ninguna.", texto)
            (lluvia / "lluvia_semanal.csv").write_text("alterado")
            with self.assertRaises(ValueError):
                doc.generar(clima, lluvia)


if __name__ == "__main__":
    unittest.main()
