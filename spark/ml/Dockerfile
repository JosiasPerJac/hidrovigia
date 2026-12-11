FROM apache/spark:3.5.10-java17-python3@sha256:f1110dcf657da69b714af4c5aa91655f966570f0bd4c3c78e5ea31163b47bb3c

USER root
RUN python3 -m pip install --no-cache-dir --only-binary=:all: --no-deps \
    --target /opt/spark-ml-deps numpy==1.26.4
RUN python3 -m pip install --no-cache-dir --only-binary=:all: --no-deps \
    --target /opt/spark-ml-deps confluent-kafka==2.12.2
ENV PYTHONPATH=/opt/spark-ml-deps
USER spark
