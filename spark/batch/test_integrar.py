"""Pruebas de la integración de /raw en /processed/casos y /processed/clima (Spark local)."""

import json
import math
import os
import unittest
from unittest import mock

from pyspark.sql import functions as F

import apoyo_pruebas as ap
import comun
import integrar
from comun import ErrorDatos, publicar, validar_catalogo


class Integracion(ap.ConSpark):
    def ejecutar(self, tablas=None, columnas=None):
        ap.escribir_raw(self.raw, tablas or ap.tablas_raw(), columnas)
        return integrar.ejecutar(self.spark, self.uri(self.raw), self.uri(self.processed), ap.DESDE, ap.HASTA,
                                 n_provincias=2)

    def falla(self, mensaje, tablas=None, columnas=None):
        with self.assertRaisesRegex(ErrorDatos, mensaje):
            self.ejecutar(tablas, columnas)
        self.assertEqual(sorted(p.name for p in self.processed.iterdir()), [], "no debe publicarse nada")

    def test_casos_con_huecos_nulos_y_solo_semanas_validadas(self):
        self.ejecutar()
        casos = {(f.provincia_cod, f.anio, f.semana_epi): f for f in self.leer("casos").collect()}
        self.assertEqual(len(casos), 2 * 9)
        for (cod, anio, semana), fila in casos.items():
            esperado = ap.dengue(cod, anio, semana) if (anio, semana) in ap.SEMANAS_DENGUE else None
            self.assertEqual(fila.casos_dengue, esperado, (cod, anio, semana))
            esperado = ap.lepto(cod, anio, semana) if (anio, semana) in ap.SEMANAS_LEPTO else None
            self.assertEqual(fila.casos_lepto, esperado, (cod, anio, semana))
        self.assertIsNone(casos[("01", 2020, 51)].casos_dengue, "una semana no validada no es cero ni se usa")
        self.assertEqual(str(casos[("09", 2020, 53)].fecha_inicio), "2020-12-27")
        self.assertTrue((self.processed / "casos/anio=2020/semana_epi=53").is_dir())
        control = json.loads((self.processed / "casos/_control.json").read_text())
        self.assertEqual(control["filas"], 18)
        self.assertEqual(control["nulos"]["casos_dengue"], 2 * 5)
        self.assertEqual(control["entradas"]["dengue"]["fuera_de_rango"], {"antes": 0, "despues": 2})
        self.assertEqual(control["entradas"]["dengue"]["estados"], {"ok": 10, "revision_negativa": 2})
        self.assertEqual(control["semanas_con_dato"]["casos_lepto"], {"2020": 1, "2021": 1})
        self.assertIn("chirps/lluvia_semanal.csv", control["fuentes"])
        control_clima = json.loads((self.processed / "clima/_control.json").read_text())
        self.assertEqual(len(control["ejecucion"]), 32)
        self.assertEqual(control["ejecucion"], control_clima["ejecucion"], "casos y clima de la misma ejecución")

    def test_clima_une_lluvia_temperatura_y_agua_con_sus_marcas(self):
        self.ejecutar()
        clima = {(f.provincia_cod, f.anio, f.semana_epi): f for f in self.leer("clima").collect()}
        self.assertEqual(len(clima), 18)
        self.assertEqual(clima[("09", 2020, 53)].lluvia_mm, ap.lluvia("09", 2020, 53))
        self.assertIsNone(clima[("09", 2020, 49)].temp_media, "una semana incompleta queda sin valor")
        self.assertEqual(clima[("01", 2020, 49)].temp_media, 20.1)
        imputada = clima[("01", 2020, 52)]
        self.assertTrue(imputada.agua_imputada)
        self.assertEqual((imputada.pct_agua, imputada.n_imagenes_s1), (ap.agua("01", 2020, 51), 0))
        self.assertFalse(clima[("09", 2020, 52)].agua_imputada)
        control = json.loads((self.processed / "clima/_control.json").read_text())
        self.assertEqual(control["entradas"]["lluvia"]["fuera_de_rango"], {"antes": 2, "despues": 2})
        self.assertEqual(control["nulos"]["temp_media"], 1)

    def test_semana_msp_sin_todas_las_provincias_falla(self):
        tablas = ap.tablas_raw()
        tablas["dengue"] = [f for f in tablas["dengue"] if (f["provincia_cod"], f["semana_epi"]) != ("09", 52)]
        self.falla("semanas sin las 2 provincias", tablas)

    def test_casos_negativos_fallan(self):
        tablas = ap.tablas_raw()
        tablas["leptospirosis"][0]["casos_semana"] = -1
        self.falla("casos semanales ausentes o negativos", tablas)

    def test_archivo_distinto_de_su_control_falla(self):
        ap.escribir_raw(self.raw, ap.tablas_raw())
        with (self.raw / ap.ARCHIVOS["lluvia"]).open("a") as f:
            f.write("\n")
        with self.assertRaisesRegex(ErrorDatos, "no coincide con su control de origen"):
            integrar.ejecutar(self.spark, self.uri(self.raw), self.uri(self.processed), ap.DESDE, ap.HASTA,
                              n_provincias=2)

    def test_cabecera_inesperada_falla(self):
        columnas = list(ap.COLUMNAS["clima"])
        columnas[-1] = "humedad"
        tablas = ap.tablas_raw()
        for fila in tablas["clima"]:
            fila["humedad"] = fila.pop("humedad_media")
        self.falla("Cabecera inesperada", tablas, {"clima": columnas})

    def test_semana_inexistente_falla(self):
        tablas = ap.tablas_raw()
        tablas["lluvia"].append(dict(tablas["lluvia"][-1], anio=2021, semana_epi=53))
        self.falla("semana inexistente 2021-SE53", tablas)

    def test_clave_repetida_falla(self):
        tablas = ap.tablas_raw()
        tablas["agua"].append(dict(tablas["agua"][3]))
        self.falla("claves repetidas", tablas)

    def test_provincia_con_nombre_distinto_del_catalogo_falla(self):
        tablas = ap.tablas_raw()
        tablas["clima"][0]["provincia"] = "AZUAI"
        self.falla("nombre distinto del catálogo", tablas)

    def test_fecha_distinta_del_calendario_cdc_falla(self):
        tablas = ap.tablas_raw()
        tablas["lluvia"][4]["fecha_inicio"] = "2020-12-21"
        self.falla("fechas distintas del calendario CDC", tablas)

    def test_marca_de_imputacion_incoherente_falla(self):
        tablas = ap.tablas_raw()
        fila = next(f for f in tablas["agua"] if f["estado"] == "imputada")
        fila["agua_imputada"] = "false"
        self.falla("marca de imputación incoherente", tablas)

    def test_valor_que_no_se_puede_convertir_falla_aunque_la_columna_no_se_use(self):
        tablas = ap.tablas_raw()
        tablas["agua"][5]["area_km2"] = "abc"
        self.falla("no se pueden convertir al esquema", tablas)

    def test_si_falla_la_comprobacion_de_clima_no_se_publica_casos(self):
        original = integrar.comprobar_tabla

        def comprobar(leido, esperado, columnas, filas):
            if columnas is integrar.SALIDA_CLIMA:
                raise ErrorDatos("clima no verificado")
            return original(leido, esperado, columnas, filas)
        with mock.patch.object(integrar, "comprobar_tabla", comprobar):
            self.falla("clima no verificado")

    def test_humedad_fuera_de_rango_falla(self):
        tablas = ap.tablas_raw()
        tablas["clima"][2]["humedad_media"] = 120
        self.falla("clima: valores ausentes o fuera de rango", tablas)


class Publicacion(ap.ConSpark):
    def df(self, valor):
        return self.spark.createDataFrame([("01", 2020, 1, valor), ("09", 2020, 1, valor)],
                                          "provincia_cod string, anio int, semana_epi int, valor int")

    def test_reemplaza_la_generacion_y_conserva_la_anterior_si_la_comprobacion_falla(self):
        destino = self.uri(self.processed / "tabla")
        publicar(self.spark, self.df(1), destino, lambda leido: {"filas": leido.count()}, {"trabajo": "prueba"})
        publicar(self.spark, self.df(2), destino, lambda leido: {"filas": leido.count()}, {"trabajo": "prueba"})
        self.assertEqual({f.valor for f in self.leer("tabla").collect()}, {2})

        def rechazar(leido):
            raise ErrorDatos("comprobación fallida")
        with self.assertRaisesRegex(ErrorDatos, "comprobación fallida"):
            publicar(self.spark, self.df(3), destino, rechazar, {"trabajo": "prueba"})
        self.assertEqual({f.valor for f in self.leer("tabla").collect()}, {2})
        self.assertEqual([p.name for p in self.processed.iterdir()], ["tabla"], "sin temporales ni copias")
        control = json.loads((self.processed / "tabla/_control.json").read_text())
        self.assertEqual((control["filas"], control["particiones"]), (2, ["anio", "semana_epi"]))
        self.assertEqual(self.leer("tabla").filter(F.col("semana_epi") == 1).count(), 2)

    def publicar_valor(self, valor):
        return publicar(self.spark, self.df(valor), self.uri(self.processed / "tabla"),
                        lambda leido: {"filas": leido.count()}, {"trabajo": "prueba"})

    def test_si_falla_el_cambio_de_nombre_final_se_restituye_la_generacion_anterior(self):
        self.publicar_valor(1)
        original = comun._renombrar
        for modo in ("excepcion", "falso"):
            def renombrar(fs, origen, destino):
                if ".tmp-" in origen.getName():
                    if modo == "excepcion":
                        raise RuntimeError("namenode no disponible")
                    return False
                return original(fs, origen, destino)
            with self.subTest(modo=modo), mock.patch.object(comun, "_renombrar", renombrar):
                with self.assertRaises((RuntimeError, ErrorDatos)):
                    self.publicar_valor(2)
                self.assertEqual({f.valor for f in self.leer("tabla").collect()}, {1})
                self.assertEqual([p.name for p in self.processed.iterdir()], ["tabla"])

    def test_una_ejecucion_interrumpida_entre_los_cambios_de_nombre_se_repara(self):
        self.publicar_valor(1)
        os.rename(self.processed / "tabla", self.processed / "tabla.anterior-interrumpida")

        def rechazar(leido):
            raise ErrorDatos("comprobación fallida")
        with self.assertRaisesRegex(ErrorDatos, "comprobación fallida"):
            publicar(self.spark, self.df(2), self.uri(self.processed / "tabla"), rechazar, {"trabajo": "prueba"})
        self.assertEqual({f.valor for f in self.leer("tabla").collect()}, {1}, "se restituye la apartada")
        self.publicar_valor(3)
        self.assertEqual({f.valor for f in self.leer("tabla").collect()}, {3})
        self.assertEqual([p.name for p in self.processed.iterdir()], ["tabla"])


class Catalogo(unittest.TestCase):
    def test_densidad_no_finita_falla(self):
        for densidad in (math.nan, math.inf, 0.0):
            filas = [{"provincia_cod": "01", "provincia": "AZUAY", "densidad_pob": densidad}]
            with self.subTest(densidad=densidad), self.assertRaisesRegex(ErrorDatos, "Densidad"):
                validar_catalogo(filas, 1)


if __name__ == "__main__":
    unittest.main()
