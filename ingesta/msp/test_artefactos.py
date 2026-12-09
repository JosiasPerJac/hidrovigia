"""Consistencia entre generaciones de inventario, tablas y consumidores."""

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from ingesta.msp.artefactos import validar_artefactos
from ingesta.msp.documentar_corte import ejecutar as documentar


class ArtefactosTest(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz=Path(self.tmp.name)
        (self.raiz/'tablas').mkdir()
        (self.raiz/'pdf').mkdir()
        (self.raiz/'pdf/a.pdf').write_bytes(b'pdf sintetico')
        inv={'gacetas':[dict(estado='descargado',ruta='pdf/a.pdf',sha256=self.sha('pdf/a.pdf'))]}
        (self.raiz/'inventario.json').write_text(json.dumps(inv))
        self.tablas=['dengue.csv','leptospirosis.csv','documentos.csv']
        for nombre in self.tablas:
            (self.raiz/'tablas'/nombre).write_text('cabecera\n')
        control={'inventario_sha256':self.sha('inventario.json'),
                 'tablas_sha256':{n:self.sha('tablas/'+n) for n in self.tablas}}
        (self.raiz/'tablas/control.json').write_text(json.dumps(control))

    def sha(self,ruta):
        return hashlib.sha256((self.raiz/ruta).read_bytes()).hexdigest()

    def test_admite_una_generacion_coherente(self):
        inv,control=validar_artefactos(self.raiz)
        self.assertEqual(control['inventario_sha256'],self.sha('inventario.json'))
        self.assertEqual(len(inv['gacetas']),1)

    def test_no_admite_nuevo_inventario_con_el_mismo_numero_de_gacetas(self):
        p=self.raiz/'inventario.json';inv=json.loads(p.read_text())
        inv['gacetas'][0]['url']='https://ejemplo.test/edicion-nueva.pdf'
        p.write_text(json.dumps(inv))
        with self.assertRaisesRegex(ValueError,'inventario'):
            validar_artefactos(self.raiz)
        with self.assertRaisesRegex(ValueError,'inventario'):
            documentar(self.raiz,self.raiz/'corte.md')

    def test_no_admite_tabla_parcialmente_sustituida(self):
        (self.raiz/'tablas/dengue.csv').write_text('otro contenido\n')
        with self.assertRaisesRegex(ValueError,'dengue.csv'):
            validar_artefactos(self.raiz)

    def test_no_admite_original_ausente_o_alterado(self):
        p=self.raiz/'pdf/a.pdf'
        p.write_bytes(b'alterado')
        with self.assertRaisesRegex(ValueError,'original'):
            validar_artefactos(self.raiz)
        p.unlink()
        with self.assertRaisesRegex(ValueError,'original'):
            validar_artefactos(self.raiz)

    def test_exige_todas_las_tablas_de_la_misma_generacion(self):
        p=self.raiz/'tablas/control.json';c=json.loads(p.read_text())
        del c['tablas_sha256']['leptospirosis.csv'];p.write_text(json.dumps(c))
        with self.assertRaises(ValueError):
            validar_artefactos(self.raiz)


if __name__=='__main__':
    unittest.main()
