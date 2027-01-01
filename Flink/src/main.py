"""Entry point for the Impact Tracer CDC streaming application."""
from __future__ import annotations

import json

from pyflink.common import WatermarkStrategy, Types
from pyflink.datastream import StreamExecutionEnvironment

from .sink import write_order_state, write_exceptions, write_to_kafka
from .sla_processor import OrderSLAProcessor, SLAConfig, OrderSLA, StageSLA
from .cdc_source import create_postgres_source

VALID_OPERATIONS = frozenset({"c", "u", "d"})

# SLA deadlines, counted from when the job first sees the order / order line
SLA_CONFIG = SLAConfig(
    order_sla=OrderSLA(
        picking=StageSLA(deadline_hours=4),
        shipping=StageSLA(deadline_hours=24),
    ),
)


def parse_event(raw: str) -> dict:
    """Turn a Debezium JSON string into a dict with the table name and order key."""
    event = json.loads(raw)
    row = event["after"] or event["before"]          # after is null on DELETE
    event["table"] = event["source"]["table"]        # "ord", "ord_line", "pckwrk_dtl"
    event["key"] = row.get("ordnum")                 # None for picks not tied to an order
    return event


def main() -> None:
    """Configure and execute the PostgreSQL CDC streaming pipeline."""

    # initialize flink execution environment which manages pipeline construction
    env = StreamExecutionEnvironment.get_execution_environment()

    # Checkpointing (interval, mode, storage) is configured in the root compose.yaml

    # java connector through pyflink gateway
    source = create_postgres_source()
    # Register the CDC source with the execution environment
    # and expose incoming database changes as a DataStream.

    events = env.from_source(
        source=source,

        # Disable event-time watermark generation since SLA
        # monitoring will use processing-time timers.
        watermark_strategy=WatermarkStrategy.no_watermarks(),

        # Operator name displayed in the Flink execution graph
        # and monitoring dashboard.
        source_name="ORD CDC Source",

        # CDC records are deserialized into JSON strings
        # by the Debezium deserialization schema.
        type_info=Types.STRING(),
    ).uid("cdc-source")  # fixed id so the CDC position is restored after a restart

    output = (
        events
        .map(parse_event, output_type=Types.PICKLED_BYTE_ARRAY())
        .filter(
            lambda event: event["op"] in VALID_OPERATIONS and event["key"]
        )
        .key_by(
            lambda event: event["key"],
            key_type=Types.STRING()
        )
        .process(OrderSLAProcessor(SLA_CONFIG),
        output_type=Types.PICKLED_BYTE_ARRAY())
        .uid("order-sla-processor")  # fixed id so order state and timers are restored after a restart

    )

    exception_stream = output.filter(
        lambda event: event["event"] in {
            "PICKING_SLA_VIOLATION",
            "SHIPPING_SLA_VIOLATION"
        }
    )
    # SLA violations from on_timer (shown in the TaskManager Stdout tab)
    exception_stream.print()

    state_stream = output.filter(
        lambda
            event: event["event"] == "ORDER_STATE_UPDATED"
    )
    state_stream.print()
    events.print()

    write_order_state(state_stream)
    write_exceptions(exception_stream)

    # Same events to Kafka, as JSON messages
    write_to_kafka(exception_stream, "sla-exceptions")
    write_to_kafka(state_stream, "order-state")

    # Submit the constructed execution graph to Flink and
    # initiate continuous CDC stream processing.
    env.execute("Impact Tracer")


if __name__ == "__main__":
    main()



