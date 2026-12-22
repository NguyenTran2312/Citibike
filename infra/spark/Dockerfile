FROM apache/spark:3.5.6
USER root
ENV PYTHONPATH=/opt/project PYTHONUNBUFFERED=1 TZ=UTC
WORKDIR /opt/project
# Drivers and workers use the same Python runtime and project mount paths.
# The Iceberg/Kafka/S3A connectors are versioned in spark-defaults.conf (spark.jars.packages).
# spark-submit looks in the local Maven repository of its user (root) before the Internet, so
# the jars and POMs it needs are put there at build time and a job starts without network,
# also with an empty spark-ivy volume. A failed download or a wrong checksum fails the build.
# connectors.sha256 lists every file; how to update it: infra/README.md.
COPY connectors.sha256 /root/.m2/
RUN mkdir /root/.m2/repository && cd /root/.m2/repository \
    && awk '{ print "url=https://repo.maven.apache.org/maven2/" $2 "\noutput=" $2 }' ../connectors.sha256 \
       | curl --fail --silent --show-error --location --create-dirs \
              --retry 5 --retry-connrefused --connect-timeout 15 --max-time 900 --config - \
    && sha256sum --check --strict --quiet ../connectors.sha256
