"""Pruebas con archivos sintéticos; la integración usa HDFS simulado localmente."""

import importlib
import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from filelock import FileLock


class DatosSinteticosTest(unittest.TestCase):
    def setUp(self):
        self.temporal = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporal.cleanup)
        self.raiz = Path(self.temporal.name)
        self.contenidos = {
            "pdf/a.pdf": b"abc",
            "paginas/indice.html": b"<html>indice</html>",
            "ejecuciones/una.json": b"{}",
            "inventario.json": json.dumps({'gacetas':[dict(estado='descargado',ruta='pdf/a.pdf',sha256=hashlib.sha256(b'abc').hexdigest())]}).encode(),
            "inventario.csv": b"ruta\n",
            "faltantes.csv": b"semana\n",
            "tablas/control.json": b"{}",
            "tablas/dengue.csv": b"provincia,casos\n01,2\n",
            "tablas/leptospirosis.csv": b"provincia,casos\n01,0\n",
            "tablas/documentos.csv": b"sha256,estado\n",
        }
        self.contenidos['tablas/control.json']=json.dumps({
            'inventario_sha256':hashlib.sha256(self.contenidos['inventario.json']).hexdigest(),
            'tablas_sha256':{n:hashlib.sha256(self.contenidos['tablas/'+n]).hexdigest()
                             for n in ['dengue.csv','leptospirosis.csv','documentos.csv']}}).encode()
        for nombre, contenido in self.contenidos.items():
            archivo = self.raiz / nombre
            archivo.parent.mkdir(parents=True, exist_ok=True)
            archivo.write_bytes(contenido)
        try:
            self.modulo = importlib.import_module("ingesta.msp.subir_hdfs")
        except ModuleNotFoundError:
            self.fail("El módulo de carga HDFS todavía no existe")


class SeleccionTest(DatosSinteticosTest):
    def test_manifiesto_debe_incluir_ambas_tablas_provinciales(self):
        manifiesto=self.modulo.seleccionar_archivos(self.raiz)
        manifiesto=[f for f in manifiesto if not f['ruta'].startswith('tablas/') or f['ruta']=='tablas/control.json']
        manifiesto.append(dict(ruta='tablas/documentos.csv',bytes=0,sha256='0'*64))
        with self.assertRaises(ValueError):
            self.modulo.validar_manifiesto(manifiesto)

    def test_seleccion_cerrada_excluye_privados_y_no_recorre_subdirectorios(self):
        for nombre in [".env", "README.md", "carga_hdfs.json", "cache/x.json",
                       "temporales/a.pdf", "inspeccion/a.pdf", "investigacion/x.csv",
                       "pdf/.env.pdf", "pdf/anidado/x.pdf", "paginas/token.json",
                       "tablas/.secreto.json", "tablas/casos.csv.tmp"]:
            archivo = self.raiz / nombre
            archivo.parent.mkdir(parents=True, exist_ok=True)
            archivo.write_text("privado", encoding="utf-8")
        manifiesto = self.modulo.seleccionar_archivos(self.raiz)
        self.assertEqual([f["ruta"] for f in manifiesto], sorted(self.contenidos))

    def test_registra_bytes_y_sha256_del_contenido(self):
        manifiesto = self.modulo.seleccionar_archivos(self.raiz)
        pdf = next(f for f in manifiesto if f["ruta"] == "pdf/a.pdf")
        self.assertEqual(pdf, {"ruta": "pdf/a.pdf", "bytes": 3,
                              "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"})

    def test_excluye_enlaces_a_archivos_y_carpetas(self):
        (self.raiz / "pdf/enlace.pdf").symlink_to(self.raiz / "inventario.json")
        (self.raiz / "pdf/carpeta").symlink_to(self.raiz / "tablas", target_is_directory=True)
        self.assertEqual([f["ruta"] for f in self.modulo.seleccionar_archivos(self.raiz)],
                         sorted(self.contenidos))
        (self.raiz / "tablas/control.json").unlink()
        (self.raiz / "tablas/control.json").symlink_to(self.raiz / "inventario.json")
        with self.assertRaises(ValueError):
            self.modulo.seleccionar_archivos(self.raiz)

    def test_rechaza_inventarios_controles_y_colecciones_ausentes(self):
        for nombre in ["inventario.json", "inventario.csv", "faltantes.csv",
                       "tablas/control.json", "pdf/a.pdf", "tablas/dengue.csv",
                       "tablas/leptospirosis.csv","tablas/documentos.csv"]:
            with self.subTest(nombre=nombre):
                archivo = self.raiz / nombre
                contenido = archivo.read_bytes()
                archivo.unlink()
                try:
                    with self.assertRaises(ValueError):
                        self.modulo.seleccionar_archivos(self.raiz)
                finally:
                    archivo.write_bytes(contenido)

    def test_carpeta_permitida_no_se_puede_reemplazar_por_enlace(self):
        (self.raiz / "pdf/a.pdf").unlink()
        (self.raiz / "pdf").rmdir()
        externo = self.raiz / "cache"
        externo.mkdir()
        (externo / "a.pdf").write_bytes(b"secreto")
        (self.raiz / "pdf").symlink_to(externo, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.modulo.seleccionar_archivos(self.raiz)

    def test_rechaza_nombres_que_hdfs_interpretaria_como_patrones(self):
        for nombre in ["pdf/a*.pdf", "pdf/a?.pdf", "pdf/a[1].pdf", "pdf/{a,b}.pdf"]:
            with self.subTest(nombre=nombre):
                (self.raiz / nombre).write_bytes(b"privado")
                try:
                    with self.assertRaises(ValueError):
                        self.modulo.seleccionar_archivos(self.raiz)
                finally:
                    (self.raiz / nombre).unlink()


DOCKER_SIMULADO = r'''import os, sys
argumentos = sys.argv[1:]
assert argumentos[:3] == ["compose", "exec", "-T"], argumentos
assert argumentos[3:7] == ["-e", "HADOOP_USER_NAME=hadoop", "-e", "HADOOP_CLIENT_OPTS=-Xmx128m"], argumentos
assert argumentos[7:10] == ["namenode", "python3", "-c"], argumentos
if os.environ.get("HDFS_SIM_FALLO") == "docker":
    print("Motor Docker no disponible", file=sys.stderr)
    sys.exit(19)
os.environ["HADOOP_USER_NAME"] = "hadoop"
os.environ["HADOOP_CLIENT_OPTS"] = "-Xmx128m"
os.execv(sys.executable, [sys.executable, "-c", argumentos[10]])
'''


HDFS_SIMULADO = r'''import json, os, shutil, sys
from pathlib import Path
from urllib.parse import urlsplit
argumentos = sys.argv[1:]
assert argumentos[0] == "dfs", argumentos
assert os.environ.get("HADOOP_USER_NAME") == "hadoop"
assert os.environ.get("HADOOP_CLIENT_OPTS") == "-Xmx128m"
with open(os.environ["HDFS_SIM_LOG"], "a") as salida:
    salida.write(json.dumps(argumentos) + "\n")
operacion = argumentos[1]
if os.environ.get("HDFS_SIM_FALLO") == operacion:
    print("Fallo HDFS simulado: " + operacion, file=sys.stderr)
    sys.exit(23)
def remoto(uri):
    url = urlsplit(uri)
    assert url.scheme == "hdfs" and url.netloc == "namenode:9000", uri
    return Path(os.environ["HDFS_SIM_ROOT"]) / url.path.lstrip("/")
if operacion == "-mkdir":
    assert argumentos[2] == "-p"
    for ruta in argumentos[3:]:
        remoto(ruta).mkdir(parents=True, exist_ok=True)
elif operacion == "-put":
    assert argumentos[2] == "-f"
    destino = remoto(argumentos[-1])
    for nombre in argumentos[3:-1]:
        origen = Path(nombre)
        if origen.is_dir():
            shutil.copytree(origen, destino / origen.name, dirs_exist_ok=True)
        else:
            shutil.copyfile(origen, destino / origen.name)
elif operacion == "-get":
    assert argumentos[2] == "-f"
    destino = Path(argumentos[-1])
    for nombre in argumentos[3:-1]:
        origen = remoto(nombre)
        assert origen.is_file(), nombre
        salida = destino / origen.name
        if origen.name == "a.pdf":
            alteracion = os.environ.get("HDFS_SIM_ALTERAR")
            if alteracion == "falta":
                continue
            if alteracion == "mismo_tamano":
                salida.write_bytes(b"xyz")
                continue
            if alteracion == "truncado":
                salida.write_bytes(b"a")
                continue
        shutil.copyfile(origen, salida)
else:
    raise AssertionError("Comando HDFS inesperado: " + operacion)
'''


class CargaSimuladaTest(DatosSinteticosTest):
    """Ejecuta el receptor real, con ejecutables Docker y HDFS falsos en PATH."""

    def setUp(self):
        super().setUp()
        self.binarios = self.raiz / "binarios"
        self.binarios.mkdir()
        for nombre, codigo in [("docker", DOCKER_SIMULADO), ("hdfs", HDFS_SIMULADO)]:
            archivo = self.binarios / nombre
            archivo.write_text(f"#!{sys.executable}\n" + codigo, encoding="utf-8")
            archivo.chmod(0o755)
        self.remoto = self.raiz / "hdfs-simulado"
        self.remoto.mkdir()
        self.temporales_remotos = self.raiz / "temporales-remotos"
        self.temporales_remotos.mkdir()
        self.log = self.raiz / "operaciones.jsonl"
        self.entorno = {**os.environ, "PATH": str(self.binarios) + os.pathsep + os.environ["PATH"],
                        "TMPDIR": str(self.temporales_remotos),
                        "HDFS_SIM_ROOT": str(self.remoto), "HDFS_SIM_LOG": str(self.log),
                        "HADOOP_USER_NAME": "hadoop", "HADOOP_CLIENT_OPTS": "-Xmx128m"}
        self.entorno.pop("HDFS_SIM_FALLO", None)
        self.entorno.pop("HDFS_SIM_ALTERAR", None)

    def ejecutar_cli(self, **entorno):
        return subprocess.run([sys.executable, "-m", "ingesta.msp.subir_hdfs",
                               "--directorio", str(self.raiz)],
                              cwd=Path(__file__).resolve().parents[2],
                              env={**self.entorno, **entorno}, capture_output=True, text=True)

    def test_carga_relectura_recibo_y_repeticion_conservan_datos_ajenos(self):
        ajeno = self.remoto / "raw/msp/pdf/ajeno.pdf"
        ajeno.parent.mkdir(parents=True)
        ajeno.write_bytes(b"datos previos")
        for numero in range(40):
            (self.raiz / f"pdf/extra-{numero}.pdf").write_bytes(b"pdf sintetico")
        for _ in range(2):
            resultado = self.ejecutar_cli()
            self.assertEqual(resultado.returncode, 0, resultado.stderr)
            recibo_path = self.raiz / "carga_hdfs.json"
            self.assertTrue(recibo_path.is_file(), "Solo una carga verificada debe escribir el recibo")
            recibo = json.loads(recibo_path.read_text(encoding="utf-8"))
            self.assertEqual(recibo["destino"], "hdfs://namenode:9000/raw/msp")
            self.assertTrue(recibo["verificado_utc"])
            self.assertEqual(len(recibo["archivos"]), 50)
            pdf = next(f for f in recibo["archivos"] if f["ruta"] == "pdf/a.pdf")
            self.assertEqual(pdf["bytes"], 3)
            self.assertEqual(pdf["sha256"], "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
            self.assertFalse((self.remoto / "raw/msp/carga_hdfs.json").exists())
            self.assertEqual(ajeno.read_bytes(), b"datos previos")
            self.assertEqual(list(self.temporales_remotos.iterdir()), [])
        operaciones = [json.loads(linea) for linea in self.log.read_text().splitlines()]
        self.assertEqual(sum(op[1] == "-put" for op in operaciones), 2)
        self.assertLessEqual(sum(op[1] == "-get" for op in operaciones), 10)
        self.assertFalse(any("ajeno.pdf" in argumento for op in operaciones for argumento in op))
        for nombre, contenido in self.contenidos.items():
            self.assertEqual((self.remoto / "raw/msp" / nombre).read_bytes(), contenido)

    def test_error_docker_o_hdfs_no_es_exito_y_limpia_temporales(self):
        for fallo in ["docker", "-mkdir", "-put", "-get"]:
            with self.subTest(fallo=fallo):
                resultado = self.ejecutar_cli(HDFS_SIM_FALLO=fallo)
                self.assertEqual(resultado.returncode, 1, resultado.stderr)
                self.assertIn("Error:", resultado.stderr)
                self.assertFalse((self.raiz / "carga_hdfs.json").exists())
                self.assertEqual(list(self.temporales_remotos.iterdir()), [])

    def test_lectura_alterada_o_faltante_no_actualiza_recibo(self):
        recibo = self.raiz / "carga_hdfs.json"
        recibo.write_text("recibo anterior", encoding="utf-8")
        for alteracion in ["mismo_tamano", "truncado", "falta"]:
            with self.subTest(alteracion=alteracion):
                resultado = self.ejecutar_cli(HDFS_SIM_ALTERAR=alteracion)
                self.assertEqual(resultado.returncode, 1, resultado.stderr)
                self.assertEqual(recibo.read_text(), "recibo anterior")
                self.assertEqual(list(self.temporales_remotos.iterdir()), [])

    def test_cli_rechaza_datos_incompletos_antes_de_cargar(self):
        (self.raiz / "tablas/control.json").unlink()
        resultado = self.ejecutar_cli()
        self.assertEqual(resultado.returncode, 1, resultado.stderr)
        self.assertFalse(self.log.exists())
        self.assertFalse((self.raiz / "carga_hdfs.json").exists())

    def test_no_carga_mientras_cambian_inventarios_o_tablas(self):
        with FileLock(self.raiz / '.descarga.lock'):
            resultado=self.ejecutar_cli()
        self.assertEqual(resultado.returncode,1,resultado.stderr)
        self.assertFalse(self.log.exists())

    def test_receptor_rechaza_rutas_de_escape_y_symlinks_antes_de_hdfs(self):
        self.assertTrue(callable(getattr(self.modulo, "programa_remoto", None)),
                        "Falta el receptor remoto comprobable")
        for nombre, enlace in [("../escape.pdf", False), ("/tmp/escape.pdf", False),
                               ("pdf/../../escape.pdf", False), ("pdf/enlace.pdf", True),
                               (".env", False), ("cache/oculto.json", False)]:
            with self.subTest(nombre=nombre):
                flujo = io.BytesIO()
                with tarfile.open(fileobj=flujo, mode="w") as archivo:
                    contenido = json.dumps(self.modulo.seleccionar_archivos(self.raiz)).encode()
                    cabecera = tarfile.TarInfo(self.modulo.NOMBRE_MANIFIESTO)
                    cabecera.size = len(contenido)
                    archivo.addfile(cabecera, io.BytesIO(contenido))
                    cabecera = tarfile.TarInfo(nombre)
                    if enlace:
                        cabecera.type = tarfile.SYMTYPE
                        cabecera.linkname = "../inventario.json"
                        archivo.addfile(cabecera)
                    else:
                        cabecera.size = 1
                        archivo.addfile(cabecera, io.BytesIO(b"x"))
                resultado = subprocess.run([sys.executable, "-c", self.modulo.programa_remoto()],
                                          input=flujo.getvalue(), env=self.entorno, capture_output=True)
                self.assertEqual(resultado.returncode, 1, resultado.stderr.decode())
                self.assertFalse(self.log.exists())
                self.assertEqual(list(self.temporales_remotos.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
