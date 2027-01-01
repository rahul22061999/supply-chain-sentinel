"""PostgreSQL and Kafka sinks for order state and SLA exceptions.

Uses Flink's JDBC connector through the Table API: the DataStream JdbcSink in
PyFlink 2.2 calls Java classes that no longer exist in the Flink 2.x JDBC
connector. Rows are buffered and flushed on every checkpoint (at-least-once);
both tables have a primary key, so a replayed row just overwrites itself.
"""

import json
from datetime import datetime
from zoneinfo import ZoneInfo

from pyflink.common import Row, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import KafkaRecordSerializationSchema, KafkaSink
from pyflink.table import DataTypes, Schema, StreamTableEnvironment, TableDescriptor

from .configuration import settings


def _local_time(ms):
    """Epoch milliseconds -> 'YYYY-MM-DD HH:MM:SS' in the WMS time zone (settings.time_zone).

    Flink keeps times as milliseconds (its timers need them); only what is
    written to the database is converted. Postgres casts the string into the
    timestamp columns.
    """
    if ms is None:
        return None
    return (
        datetime.fromtimestamp(ms / 1000, ZoneInfo(settings.time_zone))
        .strftime("%Y-%m-%d %H:%M:%S")
    )


def _state_json(event) -> str:
    # The order's state, with its deadlines as readable local times
    order = event["ord"]
    if order is not None:
        order = {**order, "shipping_deadline": _local_time(order["shipping_deadline"])}

    lines = {
        ordlin: {**line, "picking_deadline": _local_time(line["picking_deadline"])}
        for ordlin, line in event["ord_line"].items()
    }

    return json.dumps(
        {"ord": order, "ord_line": lines, "is_deleted": event["is_deleted"]},
        default=str
    )


def _jdbc_table(table: str, schema: Schema) -> TableDescriptor:
    # Same database and credentials as the CDC source (POSTGRES_* in .env).
    # With a primary key in the schema, Flink writes INSERT ... ON CONFLICT DO UPDATE.
    return (
        TableDescriptor.for_connector("jdbc")
        .schema(schema)
        # stringtype=unspecified lets plain strings fill the JSONB columns
        .option("url", f"{settings.jdbc_url}?stringtype=unspecified")
        .option("table-name", f"{settings.postgres_schema}.{table}")
        .option("username", settings.postgres_username.get_secret_value())
        .option("password", settings.postgres_password.get_secret_value())
        .option("sink.buffer-flush.max-rows", "100")
        .option("sink.buffer-flush.interval", "1s")
        .option("sink.max-retries", "3")
        .build()
    )


def _insert(rows, table: str, schema: Schema):
    # Attach the insert to the same job, so env.execute() in main.py runs it
    t_env = StreamTableEnvironment.create(rows.get_execution_environment())
    statements = t_env.create_statement_set()
    statements.add_insert(_jdbc_table(table, schema), t_env.from_data_stream(rows))
    statements.attach_as_datastream()


def write_order_state(stream):

    row_type = Types.ROW_NAMED(
        ["ordnum", "state", "updated_at"],
        [Types.STRING(), Types.STRING(), Types.STRING()]
    )

    # Convert Python dictionaries into JDBC-compatible rows
    # (state column holds only the order's state; ordnum and updated_at have their own columns)
    rows = stream.map(
        lambda event: Row(
            str(event["ordnum"]),
            _state_json(event),
            _local_time(event["updated_at"])
        ),
        output_type=row_type
    ).name("Order State Rows")

    # Persist current order state into PostgreSQL
    _insert(
        rows,
        "order_state",
        Schema.new_builder()
        .column("ordnum", DataTypes.STRING().not_null())
        .column("state", DataTypes.STRING())
        .column("updated_at", DataTypes.STRING())   # timestamp(0) column in Postgres
        .primary_key("ordnum")
        .build()
    )


def write_exceptions(stream):

    row_type = Types.ROW_NAMED(
        ["event_id", "ordnum", "ordlin", "event_type", "deadline", "payload"],
        [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING()]
    )

    # event_id keeps the deadline in milliseconds (unique and stable for replays);
    # the deadline column and payload get the readable local time
    rows = stream.map(
        lambda event: Row(
            f"{event['ordnum']}:{event.get('ordlin', '')}:"
            f"{event['event']}:{event['deadline']}",
            str(event["ordnum"]),
            event.get("ordlin"),
            event["event"],
            _local_time(event["deadline"]),
            json.dumps({**event, "deadline": _local_time(event["deadline"])}, default=str)
        ),
        output_type=row_type
    ).name("SLA Exception Rows")

    # event_id is deterministic, so a replayed violation overwrites itself with the same
    # values (status, created_at and resolved_at are not touched)
    _insert(
        rows,
        "sla_exceptions",
        Schema.new_builder()
        .column("event_id", DataTypes.STRING().not_null())
        .column("ordnum", DataTypes.STRING())
        .column("ordlin", DataTypes.STRING())
        .column("event_type", DataTypes.STRING())
        .column("deadline", DataTypes.STRING())     # timestamp(0) column in Postgres
        .column("payload", DataTypes.STRING())
        .primary_key("event_id")
        .build()
    )


# ---- Kafka ----

# Event fields holding epoch milliseconds; sent to Kafka as local times, like in Postgres
_TIME_FIELDS = {"deadline", "shipping_deadline", "picking_deadline", "updated_at"}


def _readable(value):
    """Copy of an event with its time fields as 'YYYY-MM-DD HH:MM:SS' (settings.time_zone)."""
    if isinstance(value, dict):
        return {
            key: _local_time(item) if key in _TIME_FIELDS and isinstance(item, int) else _readable(item)
            for key, item in value.items()
        }
    return value


def write_to_kafka(stream, topic: str):
    """Send each event as a JSON message to a Kafka topic.

    At-least-once: messages are flushed on every checkpoint, so after a restart a
    few may be sent again; consumers should de-duplicate (e.g. on ordnum + event + deadline).
    The topic is created on first write if it doesn't exist.
    """
    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(settings.kafka_bootstrap_servers)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

    (
        stream
        .map(lambda event: json.dumps(_readable(event), default=str), output_type=Types.STRING())
        .name(f"Kafka Messages: {topic}")
        .sink_to(sink)
        .name(f"Kafka: {topic}")
    )
