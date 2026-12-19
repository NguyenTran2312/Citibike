# Airflow with the Docker CLI and Compose plugin, for the job launcher (infra/airflow/launcher,
# docs/air01-job-launch.md). Only airflow-scheduler gets the Docker socket; the webserver and
# airflow-init use the same image without it. Binaries are the static builds of the official
# docker CLI image, pinned by digest (Docker 29.10.2, Compose 5.8.1).
FROM docker:29.10.2-cli@sha256:7033d6e9290fd5ef08d3844decb87257ec87670a62865d5be57f8fa10bbb3a08 AS docker-cli

FROM apache/airflow:2.10.5-python3.11
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker-cli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
RUN docker --version && docker compose version
