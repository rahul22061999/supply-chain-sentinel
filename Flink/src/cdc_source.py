from __future__ import annotations

from pyflink.java_gateway import get_gateway

from .configuration import settings
from pyflink.datastream.connectors.base import Source



def create_postgres_source() -> Source:
    """
    Create and configure a PostgreSQL data source client or connector.

    Returns:
        PostgreSQL data source client or connector.
    """

    # java gateway to execute java executable jar
    gateway = get_gateway()
    jvm = gateway.jvm

    # base java package for cdc capture
    cdc = jvm.org.apache.flink.cdc

    schema = settings.postgres_schema

    # Java string arrays
    schemas = gateway.new_array(jvm.java.lang.String, 1)
    schemas[0] = schema

    table_names = settings.cdc_tables
    tables = gateway.new_array(jvm.java.lang.String, len(table_names))
    for i, name in enumerate(table_names):
        tables[i] = f"{schema}.{name}"

    # Debezium configuration
    properties = jvm.java.util.Properties()

    properties.setProperty(
        "publication.name",
        settings.debezium_publication_name
    )

    properties.setProperty(
        "publication.autocreate.mode",
        "disabled"
    )

    # Build CDC source
    source = (
        cdc.connectors.postgres.source
        .PostgresSourceBuilder.PostgresIncrementalSource
        .builder()
        .hostname(settings.postgres_host)
        .port(settings.postgres_port)
        .database(settings.postgres_database)
        .username(settings.postgres_username.get_secret_value())
        .password(settings.postgres_password.get_secret_value())
        .schemaList(schemas)
        .tableList(tables)
        .slotName("impact_tracer_flink")
        .decodingPluginName("pgoutput")
        .debeziumProperties(properties)
        .startupOptions(
            cdc.connectors.base.options.StartupOptions.latest()
        )
        .deserializer(
            cdc.debezium.JsonDebeziumDeserializationSchema()
        )
        .build()
    )

    return Source(source)






