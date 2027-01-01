from __future__ import  annotations

from typing import Any

from pydantic import BaseModel, ValidationError
from .event_types import (
      APPROVAL_REQUIRED, GOAL_WAKEUP, HUMAN_DECISION, PICKING_COMPLETED, PICKING_SLA,
      SHIPPING_COMPLETED, SHIPPING_SLA,
)
from .models import (
      AgentSchedule, ApprovalRequired, HumanDecision, PickingSLACompleted, PickingSLAException,
      ShippingSLACompleted, ShippingSLAException,
)


class UnprocessableEvent(ValueError):
    """An event that can never be handled: it fails the same way on every delivery.

    Raised as this class where the event is well formed and names something missing, such as
    a state unknown to the store, and as ``InvalidEventFormat`` where the event itself is
    malformed. An adapter with a dead-letter topic parks the event there at once; one without
    acknowledges it, so that it never blocks the events behind it.
    """

class InvalidEventFormat(UnprocessableEvent):
    """A malformed event: its bytes, its envelope or its data cannot be read as declared."""


# The CloudEvents partitioning extension: the attribute an adapter orders by. Events
# sharing its value are delivered in publish order, one at a time, to one consumer.
# Producers set it, adapters read it, and neither spells the name twice.
PARTITION_KEY = "partitionkey"

EVENT_MODELS: dict[str, type[BaseModel]] = {
      PICKING_SLA: PickingSLAException,
      SHIPPING_SLA: ShippingSLAException,
      PICKING_COMPLETED: PickingSLACompleted,
      SHIPPING_COMPLETED: ShippingSLACompleted,
      GOAL_WAKEUP: AgentSchedule,
      HUMAN_DECISION: HumanDecision,
      APPROVAL_REQUIRED: ApprovalRequired,
  }

def filled(event_type: str, payload: dict[str, Any]) -> dict:
    """Validate a payload as its event type and return the event in json format. """
    event = EVENT_MODELS.get(event_type)

    if not event:
        raise ValueError(f"Unknown event type: {event_type}")
    try:
        return event.model_validate({**payload, "type": event_type}).model_dump(mode="json")
    except ValidationError as err:
        raise InvalidEventFormat(f"Invalid event type: {event_type}")
