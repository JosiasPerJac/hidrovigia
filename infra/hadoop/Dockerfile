FROM ghcr.io/apache/hadoop:3.5.0@sha256:389d4c48dcfdc34815d5ad1c4d2aa6ca85714c9c40e34d01ba5acb55b62f2d72

USER root
RUN mkdir -p /var/lib/hadoop/name /var/lib/hadoop/data /opt/hadoop-conf /opt/infra \
    && chown -R hadoop:hadoop /var/lib/hadoop /opt/hadoop-conf /opt/infra
COPY --chown=hadoop:hadoop core-site.xml hdfs-site.xml /opt/hadoop-conf/
COPY --chown=hadoop:hadoop iniciar-hdfs.sh comprobar-hdfs.py /opt/infra/
ENV HADOOP_CONF_DIR=/opt/hadoop-conf
USER hadoop
ENTRYPOINT ["/usr/local/bin/dumb-init", "--", "bash", "/opt/infra/iniciar-hdfs.sh"]
