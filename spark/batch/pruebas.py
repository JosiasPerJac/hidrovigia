"""Ejecuta las pruebas de Spark batch dentro del contenedor (spark-submit --master 'local[2]' pruebas.py).

test_calendario.py se ejecuta en el entorno local porque compara con epiweeks, que no está en la imagen.
"""

import sys
import unittest
from pathlib import Path

directorio = Path(__file__).resolve().parent
sys.path.insert(0, str(directorio))
pruebas = unittest.TestSuite(
    unittest.defaultTestLoader.loadTestsFromName(ruta.stem)
    for ruta in sorted(directorio.glob("test_*.py")) if ruta.stem != "test_calendario")
resultado = unittest.TextTestRunner(verbosity=2).run(pruebas)
sys.exit(0 if resultado.wasSuccessful() else 1)
