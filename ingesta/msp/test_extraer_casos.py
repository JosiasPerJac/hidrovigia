"""Controles de conteos y temporalidad con observaciones sintéticas."""

import unittest

from ingesta.msp.conteos import (
    identificar_periodo,
    provincia_codigo,
    semanalizar,
    validar_conteos,
)


class ConteosTest(unittest.TestCase):
    def test_ceros_deducidos_no_inventan_semanales_ni_ocultan_revision(self):
        filas=[]
        for s,rs,total in [(1,[dict(provincia='Guayas',total=4)],4),(2,[dict(provincia='Manabi',total=2)],2)]:
            for f in validar_conteos(rs,dict(total=total)):
                filas.append({**f,'enfermedad':'leptospirosis','anio':2021,'semana_epi':s})
        guayas=next(f for f in semanalizar(filas) if f['provincia_cod']=='09' and f['semana_epi']==2)
        self.assertEqual(guayas['estado'],'revision_negativa')
        self.assertIsNone(guayas['casos_semana'])

    def test_revalida_cada_fila_despues_de_deducir_blancos(self):
        with self.assertRaises(ValueError):
            validar_conteos([dict(provincia='Guayas',semanal=5),dict(provincia='Manabi',total=10)],dict(semanal=5,total=10))

    def test_semana_publicada_y_blancos_demostrados_por_totales(self):
        filas = [dict(provincia='Guayas', previo=10, semanal=2, total=12),
                 dict(provincia='Manabí', previo=5, semanal=None, total=5)]
        resultado = validar_conteos(filas, dict(previo=15, semanal=2, total=17))
        self.assertEqual(len(resultado), 24)
        porcod = {f['provincia_cod']:f for f in resultado}
        self.assertEqual(porcod['09']['casos_semana'], 2)
        self.assertEqual(porcod['13']['casos_semana'], 0)
        self.assertEqual(porcod['01']['casos_acumulados'], 0)

    def test_cumulativo_sin_columna_semanal_permanece_sin_semana(self):
        filas = [dict(provincia='Guayas', previo=None, semanal=None, total=12)]
        resultado = validar_conteos(filas, dict(previo=None, semanal=None, total=12))
        guayas = next(f for f in resultado if f['provincia_cod']=='09')
        self.assertIsNone(guayas['casos_semana'])
        self.assertEqual(guayas['casos_acumulados'], 12)

    def test_no_distribuye_residuos_ni_admite_tasas_duplicados_o_negativos(self):
        casos = [([dict(provincia='Guayas', total=10)], dict(total=11)),
                 ([dict(provincia='Guayas', total=10),dict(provincia='Guayas', total=1)], dict(total=11)),
                 ([dict(provincia='Guayas', total=1.2)], dict(total=1.2)),
                 ([dict(provincia='Guayas', total=-1)], dict(total=-1)),
                 ([dict(provincia='Guayas', previo=10, semanal=3, total=12)], dict(previo=10,semanal=3,total=12))]
        for filas, total in casos:
            with self.subTest(filas=filas), self.assertRaises(ValueError):
                validar_conteos(filas,total)

    def test_nombres_truncados_solo_si_son_univocos(self):
        self.assertEqual(provincia_codigo('SANTO DOMI..'), '23')
        self.assertEqual(provincia_codigo('ZAMORA CHINCHI..'), '19')
        self.assertEqual(provincia_codigo('CAÑAR'), '03')
        for nombre in ['C..','Otro lugar']:
            with self.subTest(nombre=nombre),self.assertRaises(ValueError):
                provincia_codigo(nombre)

    def test_periodo_de_cabecera_no_del_directorio_de_subida(self):
        self.assertEqual(identificar_periodo('DENGUE. Ecuador, SE 01-26/ 2020'),(2020,26))
        self.assertEqual(identificar_periodo('LEPTOSPIRA ECUADOR 2025 SE 01-53'),(2025,53))
        self.assertEqual(identificar_periodo('Semana Epidemiológica (SE) 26 / Ecuador año 2026'),(2026,26))
        with self.assertRaises(ValueError):
            identificar_periodo('sin periodo verificable')


class TemporalidadTest(unittest.TestCase):
    def filas(self, observaciones):
        return [dict(enfermedad='dengue', provincia_cod='09', anio=a,semana_epi=s,
                     casos_acumulados=c, casos_semana=w, metodo='publicado' if w is not None else None)
                for a,s,c,w in observaciones]

    def test_diferencias_solo_con_semana_anterior_y_reinicio_anual(self):
        resultado=semanalizar(self.filas([(2020,1,5,None),(2020,2,8,None),(2020,4,10,None),(2021,1,2,None)]))
        self.assertEqual([f['casos_semana'] for f in resultado],[5,3,None,2])

    def test_revision_negativa_no_se_recorta_a_cero_y_publicado_prevalece(self):
        resultado=semanalizar(self.filas([(2020,1,5,None),(2020,2,4,None),(2020,3,8,2)]))
        self.assertIsNone(resultado[1]['casos_semana'])
        self.assertEqual(resultado[1]['estado'],'revision_negativa')
        self.assertEqual(resultado[2]['casos_semana'],2)

    def test_anadir_futuro_no_cambia_el_pasado(self):
        antes=semanalizar(self.filas([(2020,1,5,None),(2020,3,8,None)]))
        despues=semanalizar(self.filas([(2020,1,5,None),(2020,3,8,None),(2020,4,20,None)]))
        self.assertEqual(antes,despues[:2])


if __name__=='__main__':
    unittest.main()
