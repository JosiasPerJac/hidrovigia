import unittest

from pyspark.sql import SparkSession

import calendario
from etiquetas import calcular_canal, calcular_etiquetas, distancias_estacionales


class Etiquetas(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName("pruebas-etiquetas").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_distancia_cruza_el_anio_y_trata_la_semana_53(self):
        distancias = {(anio, observada, objetivo): distancia
                      for anio, observada, objetivo, distancia in distancias_estacionales(2020, 2021)}
        self.assertEqual(distancias[2020, 53, 1], 1)
        self.assertEqual(distancias[2020, 52, 1], 2)
        self.assertEqual(distancias[2021, 52, 1], 1)
        self.assertEqual(distancias[2021, 52, 53], 1)
        self.assertEqual(distancias[2021, 1, 53], 1)
        self.assertNotIn((2021, 3, 53), distancias)

    def test_canal_usa_radio_minimo_y_solo_anios_validos(self):
        filas = [
            ("01", "dengue", 2020, 10, 0), ("01", "dengue", 2022, 10, 2),
            ("01", "dengue", 2024, 10, 4), ("01", "dengue", 2023, 11, 100),
            ("01", "dengue", 2025, 10, 1000),
            ("01", "lepto", 2022, 10, 0), ("01", "lepto", 2022, 11, 0),
            ("01", "lepto", 2023, 9, 0), ("01", "lepto", 2024, 12, 0),
            ("01", "lepto", 2021, 10, None), ("01", "lepto", 2025, 10, 2000),
            ("02", "lepto", 2022, 10, 50), ("02", "lepto", 2023, 10, 50),
        ]
        casos = self.spark.createDataFrame(
            filas, "provincia_cod string, enfermedad string, anio int, semana_epi int, casos int",
        )
        filas = calcular_canal(self.spark, casos).where("semana_epi = 10").collect()
        resultados = {(fila.provincia_cod, fila.enfermedad, fila.anio_canal): fila for fila in filas}
        dengue = resultados["01", "dengue", 2025]
        self.assertEqual((dengue.radio, dengue.anios, dengue.observaciones), (0, 3, 3))
        self.assertAlmostEqual(dengue.umbral, 6.0)
        lepto = resultados["01", "lepto", 2025]
        self.assertEqual((lepto.radio, lepto.anios, lepto.observaciones), (2, 3, 4))
        self.assertEqual(lepto.umbral, 0.0)
        self.assertNotIn(("02", "lepto", 2025), resultados)
        self.assertNotIn(("01", "lepto", 2024), resultados)
        self.assertEqual(resultados["01", "dengue", 2024].radio, 1)
        self.assertEqual(resultados["01", "dengue", 2024].anios, 3)

    def test_ventanas_por_semana_real_con_huecos_y_corte_temporal(self):
        filas = []
        casos = {
            "dengue": {1: 1, 2: 1, 3: None, 4: 0, 5: 0, 6: 0, 8: 1},
            "lepto": {1: 1, 2: 0, 3: 0, 4: 0, 5: 0, 6: 0, 8: None},
        }
        for enfermedad, brotes in casos.items():
            filas.append(("01", enfermedad, 2024, 52, calendario.indice(2024, 52), 1.0, 0, 3, 3, 0))
            filas.extend(
                ("01", enfermedad, 2025, semana, calendario.indice(2025, semana), 1.0, 0, 3, 3, brote)
                for semana, brote in brotes.items()
            )
        semanales = self.spark.createDataFrame(
            filas, "provincia_cod string, enfermedad string, anio int, semana_epi int, indice int, "
            "umbral double, radio int, anios int, observaciones int, brote int",
        )
        resultado = {(f.anio, f.semana_epi): f for f in calcular_etiquetas(semanales).collect()}
        self.assertEqual(len(resultado), 8)
        self.assertEqual((resultado[2025, 1].etiqueta_dengue, resultado[2025, 1].etiqueta_lepto), (None, 0))
        self.assertEqual(resultado[2025, 2].etiqueta_dengue, 0)
        self.assertIsNone(resultado[2025, 3].etiqueta_dengue)
        self.assertEqual(resultado[2025, 4].etiqueta_dengue, 1)
        self.assertIsNone(resultado[2024, 52].etiqueta_dengue)
        self.assertIsNone(resultado[2025, 8].etiqueta_dengue)
        self.assertEqual(resultado[2025, 1].umbral_lepto, 1.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
