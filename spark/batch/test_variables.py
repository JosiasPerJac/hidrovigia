"""Pruebas del cálculo de /processed/features con rezagos (Spark local)."""

import json
import unittest

from pyspark.sql import functions as F

import apoyo_pruebas as ap
import calendario
import integrar
import variables
from comun import ErrorDatos, crear_rejilla

DESDE_FEATURES = (2021, 1)


class Variables(ap.ConSpark):
    def preparar(self, tablas=None):
        ap.escribir_raw(self.raw, tablas or ap.tablas_raw())
        integrar.ejecutar(self.spark, self.uri(self.raw), self.uri(self.processed), ap.DESDE, ap.HASTA,
                          n_provincias=2)

    def ejecutar(self, desde=DESDE_FEATURES):
        return variables.ejecutar(self.spark, self.uri(self.raw), self.uri(self.processed), desde, ap.HASTA,
                                  n_provincias=2)

    def features(self):
        return {(f.provincia_cod, f.anio, f.semana_epi): f for f in self.leer("features").collect()}

    def test_cumple_el_contrato_de_datos(self):
        self.preparar()
        self.ejecutar()
        leido = self.leer("features")
        self.assertEqual(dict((c.name, c.dataType.simpleString()) for c in leido.schema.fields),
                         dict(variables.CONTRATO))
        self.assertEqual(len(variables.CONTRATO), 23)
        self.assertEqual(leido.count(), 2 * 4)
        self.assertTrue((self.processed / "features/anio=2021/semana_epi=4").is_dir())
        control = json.loads((self.processed / "features/_control.json").read_text())
        self.assertEqual((control["desde"], control["hasta"], control["filas"]), ("2021-SE01", "2021-SE04", 8))
        self.assertIn("processed/casos/_control.json", control["fuentes"])

    def test_rezagos_cruzan_la_se53_y_los_huecos_quedan_nulos(self):
        self.preparar()
        self.ejecutar()
        f = self.features()
        fila = f[("01", 2021, 1)]
        self.assertEqual(fila.casos_dengue, ap.dengue("01", 2021, 1))
        self.assertIsNone(fila.casos_dengue_lag1, "2020-SE53 sin semanal verificado: nulo, no cero")
        self.assertEqual(fila.casos_dengue_lag2, ap.dengue("01", 2020, 52))
        self.assertIsNone(fila.casos_dengue_lag3, "2020-SE51 no validada: nulo")
        self.assertEqual(fila.casos_dengue_lag4, ap.dengue("01", 2020, 50))
        self.assertEqual(fila.casos_lepto_lag1, ap.lepto("01", 2020, 53))
        self.assertEqual([fila[f"lluvia_lag{k}"] for k in range(1, 5)],
                         [ap.lluvia("01", 2020, s) for s in (53, 52, 51, 50)])
        self.assertEqual(fila.pct_agua, ap.agua("01", 2021, 1))
        self.assertEqual((fila.temp_media, fila.densidad_pob), (20.1, 100.0))
        guayas = f[("09", 2021, 2)]
        self.assertEqual((guayas.casos_dengue_lag1, guayas.casos_lepto), (ap.dengue("09", 2021, 1), ap.lepto("09", 2021, 2)))
        self.assertEqual(guayas.lluvia_lag1, ap.lluvia("09", 2021, 1))
        self.assertEqual(guayas.densidad_pob, 300.0)
        self.assertEqual(guayas.pct_agua, ap.agua("09", 2021, 1), "el agua imputada repite el último valor observado")

    def test_ninguna_fila_usa_informacion_de_semanas_posteriores(self):
        self.preparar()
        provincias = [dict(p, densidad_pob=float(p["densidad_pob"])) for p in ap.PROVINCIAS]
        semanas = calendario.rango(calendario.desplazar(DESDE_FEATURES, -4), ap.HASTA)
        rejilla = crear_rejilla(self.spark, provincias, semanas)
        catalogo = self.spark.createDataFrame([(p["provincia_cod"], p["densidad_pob"]) for p in provincias],
                                              "provincia_cod string, densidad_pob double")
        casos, clima = self.leer("casos"), self.leer("clima")
        corte = calendario.indice(2021, 3)
        futuro = rejilla.filter(F.col("indice") >= corte).select("provincia_cod", "anio", "semana_epi")
        casos_alterados = (casos.join(futuro.withColumn("_f", F.lit(True)), ["provincia_cod", "anio", "semana_epi"], "left")
                           .withColumn("casos_dengue", F.when(F.col("_f"), F.lit(999999)).otherwise(F.col("casos_dengue")))
                           .withColumn("casos_lepto", F.when(F.col("_f"), F.lit(999999)).otherwise(F.col("casos_lepto")))
                           .drop("_f"))
        clima_alterado = (clima.join(futuro.withColumn("_f", F.lit(True)), ["provincia_cod", "anio", "semana_epi"], "left")
                          .withColumn("lluvia_mm", F.when(F.col("_f"), F.lit(9999.0)).otherwise(F.col("lluvia_mm")))
                          .withColumn("pct_agua", F.when(F.col("_f"), F.lit(99.0)).otherwise(F.col("pct_agua")))
                          .withColumn("temp_media", F.when(F.col("_f"), F.lit(-9.0)).otherwise(F.col("temp_media")))
                          .withColumn("humedad_media", F.when(F.col("_f"), F.lit(1.0)).otherwise(F.col("humedad_media")))
                          .drop("_f"))
        inicio = calendario.indice(*DESDE_FEATURES)
        original = variables.construir_features(rejilla, casos, clima, catalogo, inicio)
        alterado = variables.construir_features(rejilla, casos_alterados, clima_alterado, catalogo, inicio)
        antes = (F.col("anio") * 100 + F.col("semana_epi")) < 202103
        self.assertEqual(original.filter(antes).exceptAll(alterado.filter(antes)).count(), 0)
        self.assertEqual(original.filter(antes).count(), 4)
        self.assertGreater(original.exceptAll(alterado).count(), 0, "las semanas desde 2021-SE03 sí cambian")

    def test_lluvia_faltante_en_el_rango_falla(self):
        tablas = ap.tablas_raw()
        tablas["lluvia"] = [f for f in tablas["lluvia"] if (f["provincia_cod"], f["anio"], f["semana_epi"]) != ("09", 2020, 52)]
        self.preparar(tablas)
        with self.assertRaisesRegex(ErrorDatos, "sin valor.*lluvia_lag2.*primera: 09 2021-SE01"):
            self.ejecutar()
        self.assertFalse((self.processed / "features").exists())

    def test_casos_y_clima_de_ejecuciones_distintas_fallan(self):
        self.preparar()
        ruta = self.processed / "clima/_control.json"
        control = json.loads(ruta.read_text())
        control["ejecucion"] = "0" * 32
        ruta.write_text(json.dumps(control))
        (self.processed / "clima/._control.json.crc").unlink()
        with self.assertRaisesRegex(ErrorDatos, "ejecuciones distintas"):
            self.ejecutar()

    def test_falta_de_semanas_de_antecedentes_falla(self):
        self.preparar()
        with self.assertRaisesRegex(ErrorDatos, "/processed/casos no cubre"):
            self.ejecutar(desde=(2020, 50))

    def test_la_verificacion_detecta_un_rezago_alterado(self):
        self.preparar()
        self.ejecutar()
        provincias = [dict(p) for p in ap.PROVINCIAS]
        semanas = calendario.rango(calendario.desplazar(DESDE_FEATURES, -4), ap.HASTA)
        rejilla = crear_rejilla(self.spark, provincias, semanas)
        catalogo = self.spark.createDataFrame([(p["provincia_cod"], float(p["densidad_pob"])) for p in provincias],
                                              "provincia_cod string, densidad_pob double")
        fuente = variables.fuente_semanal(rejilla, self.leer("casos"), self.leer("clima"))
        leido = self.leer("features")
        self.assertEqual(variables.verificar_rezagos(leido, fuente, catalogo), {"filas_verificadas": 8})
        alterado = leido.withColumn("lluvia_lag3", F.when((F.col("provincia_cod") == "09") & (F.col("semana_epi") == 2),
                                                          F.col("lluvia_lag3") + 1).otherwise(F.col("lluvia_lag3")))
        with self.assertRaisesRegex(ErrorDatos, "no coincide con la semana correspondiente: 09 2021-SE02"):
            variables.verificar_rezagos(alterado, fuente, catalogo)


if __name__ == "__main__":
    unittest.main()
