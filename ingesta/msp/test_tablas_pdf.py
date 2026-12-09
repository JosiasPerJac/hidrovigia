"""Coordenadas sintéticas para comprobar la lectura de columnas y celdas vacías."""

import unittest

from ingesta.msp.tablas_pdf import leer_tabla


def palabra(texto,x,y,ancho=None):
    return dict(text=texto,x0=x,x1=x+(ancho or len(texto)*4),top=y,bottom=y+6)


def tabla():
    return [palabra('PROVINCIA',40,100),palabra('SE',120,100),palabra('01-25',131,100),
            palabra('SE',200,100),palabra('26',211,100),palabra('Total',270,100),
            palabra('GUAYAS',40,115),palabra('1.000',122,115),palabra('10',202,115),palabra('1.010',270,115),
            palabra('MANABI',40,125),palabra('50',122,125),palabra('50',270,125),
            palabra('Total',40,135),palabra('1.050',122,135),palabra('10',202,135),palabra('1.060',270,135)]


class TablaTest(unittest.TestCase):
    def test_rango_previo_debe_terminar_en_semana_anterior(self):
        for previo in ['01-24','01-26','01-52']:
            with self.subTest(previo=previo):
                palabras=[{**w,'text':previo} if w['text']=='01-25' else w for w in tabla()]
                self.assertTrue(leer_tabla(palabras,600)['incidencias_periodo'])
        self.assertEqual(leer_tabla(tabla(),600)['incidencias_periodo'],[])

    def test_se2_admite_previo_de_una_sola_semana(self):
        palabras=[{**w,'text':'01'} if w['text']=='01-25' else {**w,'text':'2'} if w['text']=='26' else w for w in tabla()]
        self.assertEqual(leer_tabla(palabras,600)['incidencias_periodo'],[])

    def test_unidades_invertidas_no_se_aceptan_por_posicion(self):
        palabras=[palabra('Tasa',130,80),palabra('Casos',230,80),palabra('Tasa',320,80),palabra('Casos',370,80),
                  palabra('PROVINCIA',40,100),palabra('SE',120,100),palabra('01-25',131,100),
                  palabra('SE',170,100),palabra('26',181,100),palabra('SE',220,100),palabra('01-25',231,100),
                  palabra('SE',270,100),palabra('26',281,100),palabra('Total',320,100),palabra('Total',370,100)]
        for y,nombre in [(115,'GUAYAS'),(130,'Total')]:
            palabras += [palabra(nombre,40,y)]+[palabra(v,x,y) for x,v in [(125,'10'),(175,'2'),(225,'100'),(275,'20'),(325,'12'),(375,'120')]]
        self.assertEqual(leer_tabla(palabras,900)['tipo'],'columnas_multiples')

    def test_conteos_con_blanco_conservan_columnas(self):
        t=leer_tabla(tabla(),600)
        self.assertEqual(t['tipo'],'conteos')
        self.assertEqual(t['filas'][0],dict(provincia='GUAYAS',previo=1000,semanal=10,total=1010))
        self.assertIsNone(t['filas'][1]['semanal'])
        self.assertEqual(t['nacional'],dict(previo=1050,semanal=10,total=1060))
        self.assertEqual(t['semana_tabla'],26)

    def test_tasas_no_se_interpretan_como_casos(self):
        palabras=tabla()+[palabra('Tasa',120,90)]
        self.assertEqual(leer_tabla(palabras,600)['tipo'],'tasas')

    def test_formato_mixto_desconocido_no_se_declara_solo_tasas(self):
        palabras=[palabra('PROVINCIA',40,100),palabra('Tasa',120,85),palabra('Casos',200,85),
                  palabra('DCSA',120,100),palabra('DCSA',200,100),palabra('Total',280,100)]
        self.assertEqual(leer_tabla(palabras,700)['tipo'],'columnas_multiples')

    def test_titulo_de_mapa_fuera_de_tabla_no_cambia_conteos(self):
        palabras=tabla()+[palabra('Tasa',400,90)]
        self.assertEqual(leer_tabla(palabras,600)['tipo'],'conteos')

    def test_tabla_solo_acumulados_se_reconoce_por_periodo(self):
        palabras=[palabra('Prov.Domic',40,100),palabra('SE',150,100),palabra('1',163,100),
                  palabra('a',170,100),palabra('26',178,100),palabra('GUAYAS',40,115),
                  palabra('10',165,115),palabra('Total',40,125),palabra('10',165,125)]
        t=leer_tabla(palabras,600)
        self.assertEqual(t['tipo'],'conteos')
        self.assertEqual(t['filas'][0],dict(provincia='GUAYAS',previo=None,semanal=None,total=10))

    def test_falta_total_nacional_no_genera_tabla_validable(self):
        palabras=tabla()[:-4]
        with self.assertRaises(ValueError):
            leer_tabla(palabras,600)

    def test_prov_domic_separado_y_total_centrado(self):
        palabras=tabla()[1:]+[palabra('Prov',40,100),palabra('Domic',61,100)]
        palabras=[palabra('Total',80,135) if w['text']=='Total' and w['top']==135 else w for w in palabras]
        t=leer_tabla(palabras,600)
        self.assertEqual(t['nacional']['total'],1060)

    def test_provincia_con_mayuscula_inicial_e_indicador_previo(self):
        palabras=tabla()[1:]+[palabra('Inf.',25,100),palabra('Provincia',40,100)]
        self.assertEqual(leer_tabla(palabras,600)['nacional']['total'],1060)

    def test_kerning_solapado_y_total_en_negrita(self):
        palabras=tabla()[1:]+[palabra('Prov',40,100),palabra('Domic',55,100)]
        palabras=[{**w,'bottom':w['top']+10} if w['text']=='Total' and w['top']==135 else w for w in palabras]
        t=leer_tabla(palabras,600)
        self.assertEqual(t['nacional']['total'],1060)
        self.assertEqual(len(t['filas']),2)

    def test_digitos_separados_por_espaciado_en_una_celda(self):
        palabras=[]
        for w in tabla():
            palabras.extend([palabra('5',w['x0'],w['top']),palabra('0',w['x0']+5,w['top'])] if w['text']=='50' else [w])
        self.assertEqual(leer_tabla(palabras,600)['filas'][1]['total'],50)

    def test_letras_separadas_en_la_cabecera_provincial(self):
        palabras=tabla()[1:]+[palabra(c,40+i*5,100) for i,c in enumerate('PROVINCIA')]
        self.assertEqual(leer_tabla(palabras,600)['nacional']['total'],1060)

    def test_nombre_provincial_en_dos_lineas(self):
        palabras=[palabra('PROVINCIA',40,100),palabra('SE',180,100),palabra('01-25',191,100),
                  palabra('SE',240,100),palabra('26',251,100),palabra('Total',300,100),
                  palabra('SANTO',40,115),palabra('DOMINGO',65,115),palabra('DE',100,115),
                  palabra('LOS',40,122),palabra('TSACHILAS',55,122),
                  palabra('10',180,118),palabra('2',240,118),palabra('12',300,118),
                  palabra('Total',40,140),palabra('10',180,140),palabra('2',240,140),palabra('12',300,140)]
        t=leer_tabla(palabras,700)
        self.assertEqual(t['filas'][0]['provincia'],'SANTO DOMINGO DE LOS TSACHILAS')
        self.assertEqual(t['filas'][0]['semanal'],2)

    def test_conteos_y_tasas_en_columnas_distintas(self):
        palabras=[palabra('Casos',130,80),palabra('Tasa',210,80),palabra('Casos',300,80),palabra('Tasa',350,80),
                  palabra('PROVINCIA',40,100),palabra('SE',120,100),palabra('01-25',131,100),
                  palabra('SE',170,100),palabra('26',181,100),palabra('SE',220,100),palabra('01-25',231,100),
                  palabra('SE',270,100),palabra('26',281,100),palabra('Total',320,100),palabra('Total',370,100)]
        for y,nombre in [(115,'GUAYAS'),(130,'Total')]:
            palabras += [palabra(nombre,40,y),palabra('100',125,y),palabra('2',175,y),
                         palabra('12,3',225,y),palabra('0,2',275,y),palabra('102',325,y),palabra('12,5',375,y)]
        t=leer_tabla(palabras,900)
        self.assertEqual(t['tipo'],'conteos')
        self.assertEqual(t['filas'][0],dict(provincia='GUAYAS',previo=100,semanal=2,total=102))

    def test_suma_clasificaciones_y_lee_total_con_cabecera_desplazada(self):
        palabras=[palabra('PROVINCIA',40,100),palabra('DCSA',130,80),palabra('DG',210,80),palabra('DSSA',290,80),palabra('Total',370,92)]
        for x in [120,200,280]:
            palabras += [palabra('SE',x,100),palabra('01-25',x+10,100),palabra('SE',x+40,100),palabra('26',x+50,100)]
        for y,nombre in [(115,'GUAYAS'),(130,'Total')]:
            palabras += [palabra(nombre,40,y)]
            for x,v in [(125,'10'),(165,'1'),(205,'2'),(245,'1'),(285,'20'),(325,'3'),(375,'37')]:
                palabras.append(palabra(v,x,y))
        t=leer_tabla(palabras,950)
        self.assertEqual(t['tipo'],'conteos')
        self.assertEqual(t['filas'][0],dict(provincia='GUAYAS',previo=32,semanal=5,total=37))

    def test_clasificaciones_de_conteos_y_tasas_se_mantienen_separadas(self):
        palabras=[palabra('PROVINCIA',40,100),palabra('DCSA',145,70),palabra('DG',305,70),palabra('DSSA',465,70)]
        roles=[]
        x=120
        for _ in range(3):
            palabras += [palabra('Casos',x+10,82),palabra('Tasa',x+90,82)]
            for j in range(4):
                palabras += [palabra('SE',x+j*40,100),palabra('01-25' if j%2==0 else '26',x+j*40+10,100)]
            x+=160
        palabras += [palabra('Casos',610,82),palabra('Tasa',650,82),palabra('Total',610,100),palabra('Total',650,100)]
        for y,nombre in [(115,'GUAYAS'),(130,'Total')]:
            palabras += [palabra(nombre,40,y)]
            for grupo in range(3):
                for j,v in enumerate(['10','1','2,5','0,2']):
                    palabras.append(palabra(v,125+grupo*160+j*40,y))
            palabras += [palabra('33',615,y),palabra('8,1',655,y)]
        t=leer_tabla(palabras,1100)
        self.assertEqual(t['tipo'],'conteos')
        self.assertEqual(t['filas'][0],dict(provincia='GUAYAS',previo=30,semanal=3,total=33))

    def test_titulo_de_tasas_alejado_no_se_toma_por_conteos(self):
        palabras=tabla()+[palabra('Tasa',120,55)]
        self.assertEqual(leer_tabla(palabras,600)['tipo'],'tasas')

    def test_mencion_de_tasa_en_parrafo_no_es_cabecera_de_tasas(self):
        palabras=tabla()+[palabra('La',90,55),palabra('tasa',104,55),palabra('de letalidad',124,55)]
        self.assertEqual(leer_tabla(palabras,600)['tipo'],'conteos')


if __name__=='__main__':
    unittest.main()
