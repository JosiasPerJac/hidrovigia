FROM apache/spark:3.5.10-java17-python3@sha256:f1110dcf657da69b714af4c5aa91655f966570f0bd4c3c78e5ea31163b47bb3c

USER root
RUN python3 -m pip install --no-cache-dir --only-binary=:all: --no-deps \
    --target /opt/spark-ml-deps numpy==1.26.4
RUN python3 -m pip install --no-cache-dir --only-binary=:all: --no-deps \
    --target /opt/spark-ml-deps confluent-kafka==2.12.2
COPY kafka-jars.txt /tmp/kafka-jars.txt
RUN python3 - <<'PY'
from hashlib import sha256
from pathlib import Path
from urllib.request import urlopen

repo = 'https://repo.maven.apache.org/maven2/'
manifiesto = Path('/tmp/kafka-jars.txt')
for linea in manifiesto.read_text().splitlines():
    esperado, ruta = linea.split()
    with urlopen(repo + ruta, timeout=45) as descarga:
        contenido = descarga.read()
    if sha256(contenido).hexdigest() != esperado:
        raise ValueError(f'Huella inesperada para {ruta}')
    (Path('/opt/spark/jars') / Path(ruta).name).write_bytes(contenido)
manifiesto.unlink()
PY
ENV PYTHONPATH=/opt/spark-ml-deps
USER spark
