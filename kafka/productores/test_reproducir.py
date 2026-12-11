import argparse
import json
import unittest

from comun import N_PROVINCIAS, ErrorDatos
from reproducir import agrupar, pausa_valida


def semana(anio, numero):
    return [{"provincia_cod": f"{p:02}", "anio": anio, "semana_epi": numero,
             "casos_dengue": None, "casos_lepto": 0} for p in range(1, N_PROVINCIAS + 1)]


class Reproduccion(unittest.TestCase):
    def test_json_conserva_nulos_ceros_y_codigo(self):
        grupos = agrupar(semana(2020, 53) + semana(2021, 1), [(2020, 53), (2021, 1)], "casos-reportados")
        fila = json.loads(grupos[2020, 53][b"01"])
        self.assertEqual(fila["provincia_cod"], "01")
        self.assertIsNone(fila["casos_dengue"])
        self.assertEqual(fila["casos_lepto"], 0)
        self.assertEqual(len(grupos[2021, 1]), N_PROVINCIAS)

    def test_rechaza_filas_duplicadas_y_semanas_incompletas(self):
        filas = semana(2021, 1)
        with self.assertRaisesRegex(ErrorDatos, "duplicado"):
            agrupar(filas + filas[:1], [(2021, 1)], "casos-reportados")
        with self.assertRaisesRegex(ErrorDatos, "cobertura provincial"):
            agrupar(filas, [(2021, 1), (2021, 2)], "casos-reportados")

    def test_pausa_acepta_cero_y_rechaza_valores_invalidos(self):
        self.assertEqual(pausa_valida("0"), 0.0)
        self.assertEqual(pausa_valida("0.25"), 0.25)
        for valor in ("-1", "nan", "inf"):
            with self.subTest(valor=valor), self.assertRaises(argparse.ArgumentTypeError):
                pausa_valida(valor)


if __name__ == "__main__":
    unittest.main(verbosity=2)
