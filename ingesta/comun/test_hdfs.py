import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from ingesta.comun import hdfs


DOCKER_SIMULADO = r'''import os, sys
argumentos = sys.argv[1:]
assert argumentos[:3] == ["compose", "exec", "-T"], argumentos
assert argumentos[3:7] == ["-e", "HADOOP_USER_NAME=hadoop", "-e", "HADOOP_CLIENT_OPTS=-Xmx128m"], argumentos
assert argumentos[7:10] == ["namenode", "python3", "-c"], argumentos
if os.environ.get("HDFS_SIM_FALLO") == "docker":
    sys.exit(19)
os.execv(sys.executable, [sys.executable, "-c", argumentos[10], *argumentos[11:]])
'''

HDFS_SIMULADO = r'''import os, shutil, sys
from pathlib import Path
from urllib.parse import urlsplit
argumentos = sys.argv[1:]
assert argumentos[0] == "dfs", argumentos
operacion = argumentos[1]
if os.environ.get("HDFS_SIM_FALLO") == operacion:
    sys.exit(23)
def remoto(uri):
    url = urlsplit(uri)
    assert url.scheme == "hdfs" and url.netloc == "namenode:9000", uri
    return Path(os.environ["HDFS_SIM_ROOT"]) / url.path.lstrip("/")
if operacion == "-mkdir":
    remoto(argumentos[3]).mkdir(parents=True, exist_ok=True)
elif operacion == "-put":
    destino = remoto(argumentos[-1])
    for nombre in argumentos[3:-1]:
        origen = Path(nombre)
        if origen.is_dir():
            shutil.copytree(origen, destino / origen.name, dirs_exist_ok=True)
        else:
            shutil.copyfile(origen, destino / origen.name)
elif operacion == "-rm":
    assert argumentos[2] == "-f", argumentos
    remoto(argumentos[3]).unlink(missing_ok=True)
elif operacion == "-get":
    destino = Path(argumentos[-1])
    for nombre in argumentos[3:-1]:
        origen = remoto(nombre)
        if os.environ.get("HDFS_SIM_ALTERAR") == origen.name:
            (destino / origen.name).write_bytes(b"otro")
            continue
        shutil.copyfile(origen, destino / origen.name)
'''


class CargaSimuladaTest(unittest.TestCase):
    def setUp(self):
        self.temporal = tempfile.TemporaryDirectory()
        raiz = Path(self.temporal.name)
        self.datos = raiz / "datos"
        (self.datos / "respuestas").mkdir(parents=True)
        (self.datos / "respuestas/lote_001.json").write_text("[1]")
        (self.datos / "tabla.csv").write_text("a,b\n1,2\n")
        (self.datos / "control.json").write_text("{}")
        self.remoto = raiz / "hdfs"
        self.remoto.mkdir()
        binarios = raiz / "bin"
        binarios.mkdir()
        for nombre, codigo in (("docker", DOCKER_SIMULADO), ("hdfs", HDFS_SIMULADO)):
            archivo = binarios / nombre
            archivo.write_text(f"#!{sys.executable}\n{codigo}")
            archivo.chmod(0o755)
        entorno = {"PATH": f"{binarios}{os.pathsep}{os.environ['PATH']}", "HDFS_SIM_ROOT": str(self.remoto)}
        self.parche = mock.patch.dict(os.environ, entorno)
        self.parche.start()

    def tearDown(self):
        self.parche.stop()
        self.temporal.cleanup()

    def test_carga_relee_y_publica_el_control_al_final(self):
        rutas = ["respuestas/lote_001.json", "tabla.csv", "control.json"]
        recibo = hdfs.cargar(self.datos, rutas, "control.json", "/raw/clima")
        self.assertEqual((self.remoto / "raw/clima/respuestas/lote_001.json").read_text(), "[1]")
        self.assertEqual((self.remoto / "raw/clima/control.json").read_text(), "{}")
        self.assertEqual([a["ruta"] for a in recibo["archivos"]][-1], "control.json")
        guardado = json.loads((self.datos / "carga_hdfs.json").read_text())
        self.assertEqual(guardado["destino"], "hdfs://namenode:9000/raw/clima")
        # Repetir sustituye los archivos y conserva otros contenidos del destino.
        (self.remoto / "raw/clima/ajeno.txt").write_text("x")
        (self.datos / "tabla.csv").write_text("a,b\n3,4\n")
        hdfs.cargar(self.datos, rutas, "control.json", "/raw/clima")
        self.assertEqual((self.remoto / "raw/clima/tabla.csv").read_text(), "a,b\n3,4\n")
        self.assertTrue((self.remoto / "raw/clima/ajeno.txt").exists())

    def test_relectura_distinta_o_fallo_no_genera_recibo(self):
        for entorno in ({"HDFS_SIM_ALTERAR": "tabla.csv"}, {"HDFS_SIM_FALLO": "-put"},
                        {"HDFS_SIM_FALLO": "docker"}):
            with self.subTest(entorno), mock.patch.dict(os.environ, entorno):
                with self.assertRaises(ValueError):
                    hdfs.cargar(self.datos, ["tabla.csv", "control.json"], "control.json", "/raw/clima")
                self.assertFalse((self.datos / "carga_hdfs.json").exists())

    def test_control_no_se_publica_si_fallan_los_datos(self):
        with mock.patch.dict(os.environ, {"HDFS_SIM_ALTERAR": "tabla.csv"}):
            with self.assertRaises(ValueError):
                hdfs.cargar(self.datos, ["tabla.csv", "control.json"], "control.json", "/raw/clima")
        self.assertFalse((self.remoto / "raw/clima/control.json").exists())

    def test_recarga_fallida_retira_el_control_y_el_recibo_anteriores(self):
        rutas = ["tabla.csv", "control.json"]
        hdfs.cargar(self.datos, rutas, "control.json", "/raw/clima")
        (self.datos / "tabla.csv").write_text("a,b\n5,6\n")
        with mock.patch.dict(os.environ, {"HDFS_SIM_ALTERAR": "tabla.csv"}):
            with self.assertRaises(ValueError):
                hdfs.cargar(self.datos, rutas, "control.json", "/raw/clima")
        # Los datos nuevos ya no quedan acreditados por el control ni por el recibo de la carga previa.
        self.assertFalse((self.remoto / "raw/clima/control.json").exists())
        self.assertFalse((self.datos / "carga_hdfs.json").exists())

    def test_rechaza_rutas_destinos_y_enlaces(self):
        for ruta in ("../fuera.csv", ".oculto", "a/../b", "/abs.csv", "con espacio.csv", "a*b"):
            with self.subTest(ruta), self.assertRaises(ValueError):
                hdfs.manifiesto(self.datos, [ruta])
        with self.assertRaises(ValueError):
            hdfs.subir(self.datos, ["tabla.csv"], "/processed/features")
        (self.datos / "enlace.csv").symlink_to(self.datos / "tabla.csv")
        with self.assertRaisesRegex(ValueError, "Enlace"):
            hdfs.manifiesto(self.datos, ["enlace.csv"])


if __name__ == "__main__":
    unittest.main()
