"""Contrasta el calendario sin dependencias con epiweeks (se ejecuta en el entorno local)."""

import unittest
from datetime import date, timedelta

from epiweeks import Week, Year

import calendario


class Calendario(unittest.TestCase):
    def test_inicio_y_numero_de_semanas_coinciden_con_epiweeks(self):
        for anio in range(2000, 2036):
            self.assertEqual(calendario.inicio_anio(anio), Week(anio, 1, system="cdc").startdate(), anio)
            self.assertEqual(calendario.semanas_del_anio(anio), Year(anio, system="cdc").totalweeks(), anio)

    def test_semana_de_cada_dia_coincide_con_epiweeks(self):
        dia = date(2015, 12, 1)
        while dia < date(2028, 1, 31):
            esperada = Week.fromdate(dia, system="cdc")
            self.assertEqual(calendario.semana_de(dia), (esperada.year, esperada.week), dia)
            dia += timedelta(days=1)

    def test_rango_consecutivo_con_indice_absoluto(self):
        semanas = calendario.rango((2020, 52), (2021, 2))
        self.assertEqual([(s["anio"], s["semana_epi"]) for s in semanas],
                         [(2020, 52), (2020, 53), (2021, 1), (2021, 2)])
        self.assertEqual([s["indice"] for s in semanas], list(range(semanas[0]["indice"], semanas[0]["indice"] + 4)))
        self.assertEqual(semanas[1]["fecha_inicio"], date(2020, 12, 27))
        self.assertEqual(calendario.desplazar((2021, 1), -1), (2020, 53))
        self.assertEqual(calendario.desplazar((2020, 1), -4), (2019, 49))

    def test_semana_inexistente_se_rechaza(self):
        with self.assertRaises(ValueError):
            calendario.inicio_semana(2021, 53)
        with self.assertRaises(ValueError):
            calendario.rango((2021, 3), (2021, 2))


if __name__ == "__main__":
    unittest.main()
