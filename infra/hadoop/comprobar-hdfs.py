"""Comprueba disponibilidad de HDFS mediante sus métricas HTTP."""

import json
import sys
from urllib.request import urlopen


try:
    role = sys.argv[1]
    if role == "namenode":
        url = "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo"
        with urlopen(url, timeout=3) as response:
            node = json.load(response)["beans"][0]
        assert not node["Safemode"], "Namenode en modo seguro"
        assert json.loads(node["LiveNodes"]), "No hay datanodes registrados"
    elif role == "datanode":
        url = "http://localhost:9864/jmx?qry=Hadoop:service=DataNode,name=DataNodeInfo"
        with urlopen(url, timeout=3) as response:
            assert json.load(response)["beans"], "Datanode no disponible"
    else:
        raise ValueError(f"Servicio HDFS no válido: {role}")
except Exception as error:
    print(f"HDFS no disponible: {error}", file=sys.stderr)
    sys.exit(1)
