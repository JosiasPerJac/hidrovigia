import unittest

from pyspark.sql import SparkSession, functions as F

import calendario
from alertas import CLAVES, construir_variables, nivel_riesgo


class Alertas(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName("pruebas-alertas").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_rezagos_cruzan_semana_53_y_preservan_nulos(self):
        semanas = calendario.rango((2020, 50), (2021, 2))
        filas = []
        for n, semana in enumerate(semanas):
            clave = ("replay-1", "01", semana["indice"], semana["anio"], semana["semana_epi"])
            filas.append(("casos-reportados", *clave, None if n == 3 else n, n + 1, None, None, None, None))
            filas.append(("clima", *clave, None, None, 10.0 + n, 22.0, 50.0, 0.1))
        # El clima de la semana 53 se recibió tarde y luego volvió a recibirse.
        atrasado = filas.pop(7)
        filas.extend((atrasado, atrasado))
        # Un evento de otra reproducción no puede completar los rezagos del primero.
        filas.append(("clima", "replay-2", *atrasado[2:]))
        esquema = ("topic string, reproduccion_id string, provincia_cod string, indice int, anio int, semana_epi int, "
                   "casos_dengue int, casos_lepto int, lluvia_mm double, temp_media double, "
                   "humedad_media double, pct_agua double")
        historial = self.spark.createDataFrame(filas, esquema)
        afectados = historial.select(*CLAVES).distinct()
        catalogo = self.spark.createDataFrame([("01", "AZUAY", 100.0)], "provincia_cod string, provincia string, densidad_pob double")
        antes = construir_variables(historial.filter(~((F.col("topic") == "clima") & (F.col("reproduccion_id") == "replay-1")
                                                       & (F.col("semana_epi") == 53))), afectados, catalogo)
        self.assertTrue(antes.isEmpty())
        despues = construir_variables(historial, afectados, catalogo).orderBy("indice").collect()
        self.assertEqual([(f.anio, f.semana_epi) for f in despues], [(2021, 1), (2021, 2)])
        self.assertIsNone(despues[0].casos_dengue_lag1)
        self.assertEqual(despues[1].lluvia_lag2, 13.0)
        self.assertEqual(despues[0].densidad_pob, 100.0)

    def test_umbrales_inclusivos(self):
        datos = self.spark.createDataFrame([(0.09,), (0.10,), (0.199,), (0.20,)], "p double")
        filas = datos.select("p", nivel_riesgo(F.col("p"), 0.20).alias("nivel")).orderBy("p").collect()
        self.assertEqual([f.nivel for f in filas], ["bajo", "medio", "medio", "alto"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
