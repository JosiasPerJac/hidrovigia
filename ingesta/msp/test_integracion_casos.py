import unittest
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory
from filelock import FileLock, Timeout
import csv
import hashlib
import json
import io
from contextlib import redirect_stdout

from ingesta.msp.extraer_casos import _cabecera, elegir_documentos, main, ejecutar, contrastar_narrativa
from ingesta.msp.test_tablas_pdf import palabra
from ingesta.msp.documentar_corte import resumir_semanas
from ingesta.msp.conteos import PROVINCIAS,validar_conteos
from ingesta.msp.artefactos import validar_artefactos


def documento(sha,casos,semana=2):
    return dict(sha256=sha,estado='ok',enfermedad='dengue',anio=2020,semana_epi=semana,
                observaciones=[dict(provincia_cod='09',casos_acumulados=casos,casos_semana=casos)])


class SeleccionTest(unittest.TestCase):
    def test_mismo_pdf_en_dos_colecciones_no_reutiliza_otra_enfermedad(self):
        with TemporaryDirectory() as temporal:
            raiz=Path(temporal)
            geo=raiz/'data/geo';geo.mkdir(parents=True)
            with (geo/'catalogo_provincias.csv').open('w') as salida:
                writer=csv.DictWriter(salida,fieldnames=['provincia_cod','provincia']);writer.writeheader()
                writer.writerows(dict(provincia_cod=c,provincia=n) for c,n in PROVINCIAS.items())
            msp=raiz/'msp';(msp/'pdf').mkdir(parents=True)
            (msp/'pdf/a.pdf').write_bytes(b'pdf sintetico')
            resumen=hashlib.sha256(b'pdf sintetico').hexdigest()
            gacetas=[dict(estado='descargado',serie=s,anio=2020,semana_epi=2,sha256=resumen,ruta='pdf/a.pdf',url='https://ejemplo.test/a.pdf') for s in ['vectoriales','zoonoticas']]
            (msp/'inventario.json').write_text(json.dumps(dict(gacetas=gacetas,resumen={})))
            def analizar(ruta,enfermedad,cache):
                n=1 if enfermedad=='dengue' else 2
                return dict(estado='ok',anio=2020,semana_epi=2,pagina=1,nacional=dict(total=n),
                            observaciones=validar_conteos([dict(provincia='Guayas',total=n)],dict(total=n)))
            with patch('ingesta.msp.extraer_casos.RAIZ',raiz),patch('ingesta.msp.extraer_casos.analizar_documento',side_effect=analizar) as lector,redirect_stdout(io.StringIO()):
                control=ejecutar(msp,[2020])
            self.assertEqual(lector.call_count,2)
            self.assertEqual({d['enfermedad']:d['nacional']['total'] for d in control['documentos']},dict(dengue=1,leptospirosis=2))
            validar_artefactos(msp)

    def test_contradiccion_nacional_conserva_cifras_y_procedencia(self):
        palabras=[palabra('Durante el año 2023, hasta la SE 26 se notificaron 900 casos',40,80),
                  palabra('Para el año 2024, hasta la SE 26 se notificaron 41.337 casos',40,100),
                  palabra('Para el año 2024, hasta la SE 25 se notificaron 40.000 casos',40,120)]
        controles=contrastar_narrativa(palabras,(2024,26),dict(total=41377))
        self.assertEqual(len(controles),1)
        self.assertEqual(controles[0]['total_narrativa'],41337)
        self.assertEqual(controles[0]['total_tabla'],41377)
        self.assertEqual(controles[0]['estado'],'total_narrativo_discrepante')
        self.assertIn('41.337',controles[0]['texto'])

    def test_extraer_no_lee_una_descarga_en_curso(self):
        with TemporaryDirectory() as temporal:
            with FileLock(Path(temporal)/'.descarga.lock'):
                with self.assertRaises(Timeout):
                    ejecutar(Path(temporal),[2020])

    def test_periodo_no_respaldado_por_indice_no_se_incorpora(self):
        d=documento('a',3)
        d['etiquetas_indice']=[(2020,3)]
        filas,_=elegir_documentos([d])
        self.assertEqual(filas,[])

    def test_pdf_repetido_admite_periodo_si_una_etiqueta_coincide(self):
        d=documento('a',3)
        d['etiquetas_indice']=[(2020,2),(2020,3)]
        filas,_=elegir_documentos([d])
        self.assertEqual(len(filas),1)

    def test_cli_cobertura_parcial_requiere_bandera_explicita(self):
        control={'documentos':[{'estado':'solo_tasas'}],'conflictos':[]}
        with patch('ingesta.msp.extraer_casos.ejecutar',return_value=control):
            with patch('sys.argv',['extraer_casos']):
                self.assertEqual(main(),1)
            with patch('sys.argv',['extraer_casos','--permitir-cobertura-parcial']):
                self.assertEqual(main(),0)

    def test_semana_completa_exige_24_provincias_validas_sin_repetidos(self):
        filas=[dict(anio=2024,semana_epi=s,provincia_cod=f'{i:02}',estado='ok') for s in [1,2] for i in range(1,25)]
        filas[0]['estado']='sin_base_consecutiva'
        resumen=resumir_semanas(filas)
        self.assertEqual(resumen['semanas_completas'],[2])
        self.assertEqual(resumen['filas_validas'],47)
        filas.append(dict(filas[-1]))
        self.assertEqual(resumir_semanas(filas)['semanas_completas'],[])

    def test_cabecera_con_letras_separadas_no_usa_historico_del_parrafo(self):
        palabras=[palabra(c,40+i*8,40) for i,c in enumerate('DENGUE')]
        palabras += [palabra('Ecuador,',110,40),palabra('SE',150,40),palabra('01-26/',170,40),palabra('2024',210,40)]
        palabras += [palabra('Dengue',40,100),palabra('SE',100,100),palabra('01-53/',120,100),palabra('2020',170,100)]
        self.assertEqual(_cabecera(palabras,'dengue')[0],(2024,26))

    def test_cabecera_de_gaceta_leptospirosis(self):
        palabras=[palabra('GACETA EPIDEMIOLOGICA DE ENFERMEDADES ZOONOTICAS: LEPTOSPIROSIS',40,40),
                  palabra('SE 1 a 26 ECUADOR 2021',100,55)]
        self.assertEqual(_cabecera(palabras,'leptospirosis')[0],(2021,26))

    def test_anio_explicitado_en_parrafo_de_la_misma_semana(self):
        palabras=[palabra('DENGUE - SE 1 a SE 12',40,40),
                  palabra('Durante 2022 se notificaron casos',40,100),
                  palabra('Para el año 2023, en la SE 12 se notificaron 432 casos',40,115)]
        self.assertEqual(_cabecera(palabras,'dengue')[0],(2023,12))

    def test_dos_originales_equivalentes_no_duplican_casos(self):
        filas,conflictos=elegir_documentos([documento('b',3),documento('a',3)])
        self.assertEqual(len(filas),1)
        self.assertEqual(filas[0]['casos_semana'],3)
        self.assertEqual(conflictos,[])

    def test_versiones_discrepantes_no_se_escogen_por_orden(self):
        for docs in [[documento('b',3),documento('a',4)],[documento('a',4),documento('b',3)]]:
            filas,conflictos=elegir_documentos(docs)
            self.assertEqual(filas,[])
            self.assertEqual(len(conflictos),1)

    def test_tasas_y_documentos_invalidos_no_entran_en_casos(self):
        d=documento('b',99);d['estado']='solo_tasas'
        filas,_=elegir_documentos([documento('a',3),d])
        self.assertEqual(len(filas),1)
        self.assertEqual(filas[0]['casos_semana'],3)


if __name__=='__main__':
    unittest.main()
