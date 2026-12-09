FROM apache/kafka:4.1.2@sha256:5cc2a2fd93fa2687b44015eee04fb2c3edd9e526bd64bf8bec5ff1e268772e0e AS kafka
FROM ghcr.io/apache/hadoop:3.5.0@sha256:389d4c48dcfdc34815d5ad1c4d2aa6ca85714c9c40e34d01ba5acb55b62f2d72

COPY --from=kafka /opt/kafka /opt/kafka
COPY iniciar-cluster.sh /opt/infra/iniciar-cluster.sh
ENTRYPOINT ["/usr/local/bin/dumb-init", "--", "bash", "/opt/infra/iniciar-cluster.sh"]
