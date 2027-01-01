# Impact Tracer Flink image: JobManager and TaskManager run the same image.
# Build context is this folder (flink/); the root compose.yaml builds it with
#   build: { context: ./flink }
# Everything Flink needs lives here: this Dockerfile, start-job.sh, flink.sh,
# requirements.txt and src/.


# Stage 1: official Flink image, trimmed before anything is copied out of it
FROM flink:2.2.1-java17 AS flink-runtime

# Drop examples and optional jars; keep flink-python jar and opt/python (needed for Python jobs)
RUN rm -rf /opt/flink/examples \
    && find /opt/flink/opt -maxdepth 1 -type f ! -name 'flink-python-*.jar' -delete


# Stage 2: build the Python venv. apache-flink has no prebuilt ARM (Apple Silicon)
# package, so pip compiles it; gcc lives only in this stage, not the final image.
FROM python:3.11-slim-bookworm AS flink-python-build

RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt

# The apache-flink pip package bundles its own copy of the Flink jars (~335 MB),
# unused here because Flink runs from FLINK_HOME, so they are deleted along with
# every library's test code (tests/ dirs, *_test.py) and pyarrow's C headers.
RUN python -m venv /opt/pyflink \
    && /opt/pyflink/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
    && SP="$(/opt/pyflink/bin/python -c 'import site; print(site.getsitepackages()[0])')" \
    && find "$SP/pyflink" -name '*.jar' -delete \
    && find "$SP" -type d -name tests -prune -exec rm -rf {} + \
    && find "$SP" -type f \( -name '*_test.py' -o -name '*_test.cpython-*.pyc' \) -delete \
    && rm -rf "$SP/pyarrow/include"


# Stage 3: runtime image
FROM python:3.11-slim-bookworm AS flink

# Flink runtime dependencies (Java is copied from the Flink image below)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gettext-base \
    libsnappy1v5 \
    libjemalloc2 \
    procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "/usr/lib/$(uname -m)-linux-gnu/libjemalloc.so.2" "/usr/lib/$(uname -m)-linux-gnu/libjemalloc.so"
# (the entrypoint loads libjemalloc.so; Debian only ships libjemalloc.so.2)

# Create Flink user
RUN groupadd --system --gid 9999 flink \
    && useradd --system --uid 9999 --gid flink \
    --home-dir /opt/flink flink

# Java and Flink runtime
COPY --from=flink-runtime /opt/java/openjdk /opt/java/openjdk
COPY --from=flink-runtime --chown=flink:flink /opt/flink /opt/flink
COPY --from=flink-runtime /docker-entrypoint.sh /docker-entrypoint.sh

ENV JAVA_HOME=/opt/java/openjdk
ENV FLINK_HOME=/opt/flink
ENV PATH="/opt/pyflink/bin:/opt/flink/bin:${JAVA_HOME}/bin:${PATH}"
ENV PYTHONPATH=/opt/app

# Python venv, built in stage 2
COPY --from=flink-python-build /opt/pyflink /opt/pyflink

# Install CDC connector
ARG CDC_VERSION=3.7.0-2.2

ADD --chown=flink:flink \
    "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-postgres-cdc/${CDC_VERSION}/flink-sql-connector-postgres-cdc-${CDC_VERSION}.jar" \
    /opt/flink/lib/postgres-cdc.jar

# JDBC connector + its PostgreSQL dialect, for the sinks in src/sink.py
# (the Postgres driver itself is already inside postgres-cdc.jar)
ARG JDBC_VERSION=4.1.0-2.2

ADD --chown=flink:flink \
    "https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc-core/${JDBC_VERSION}/flink-connector-jdbc-core-${JDBC_VERSION}.jar" \
    /opt/flink/lib/flink-connector-jdbc-core.jar

ADD --chown=flink:flink \
    "https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc-postgres/${JDBC_VERSION}/flink-connector-jdbc-postgres-${JDBC_VERSION}.jar" \
    /opt/flink/lib/flink-connector-jdbc-postgres.jar

# Required by the Postgres dialect's lineage plugin, which loads with the connector
ADD --chown=flink:flink \
    "https://repo.maven.apache.org/maven2/io/openlineage/openlineage-java/1.32.0/openlineage-java-1.32.0.jar" \
    /opt/flink/lib/openlineage-java.jar

# Kafka connector, for write_to_kafka in src/sink.py (release built for Flink 2.2)
ARG KAFKA_CONNECTOR_VERSION=5.1.0-2.2

ADD --chown=flink:flink \
    "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" \
    /opt/flink/lib/kafka-connector.jar

# State directories
RUN mkdir -p /opt/flink/state/checkpoints \
    /opt/flink/state/savepoints \
    && chown -R flink:flink /opt/flink/state

WORKDIR /opt/app

COPY --chown=flink:flink --chmod=755 start-job.sh /opt/app/start-job.sh
COPY --chown=flink:flink src/ /opt/app/src/

USER flink

ENTRYPOINT ["/docker-entrypoint.sh"]

EXPOSE 6123 8081

# Default: run the JobManager in application mode, which starts src/main.py on boot,
# resuming from the newest checkpoint (see start-job.sh).
# (The flink-taskmanager service in the root compose.yaml overrides this with `command: taskmanager`.)
CMD ["/opt/app/start-job.sh"]
