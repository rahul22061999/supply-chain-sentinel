"""This section defined bounded model context for the application."""
from datetime import datetime, timezone
from typing import Literal, Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, AwareDatetime

from backend.server.event_types import (
    APPROVAL_REQUIRED, HUMAN_DECISION, PICKING_COMPLETED, SHIPPING_COMPLETED,
)


class PickingSLAException(BaseModel, extra="allow"):

    exception_id: str
    type: str = "picking.sla.exception"
    ordnum: str
    ordlin: str
    prtnum: str | None = None
    required_qty: int
    picked_qty: int
    remaining_qty: int
    picking_deadline: str


class ShippingSLAException(BaseModel, extra="allow"):

    exception_id: str
    type: str = "shipping.sla.exception"
    ordnum: str
    shipping_deadline: str
    lines_total: int
    lines_picked: int
    fully_picked: bool


# Late completions: exception_id is the violation's, so they reach the same agent thread
class PickingSLACompleted(BaseModel, extra="allow"):

    exception_id: str
    type: str = PICKING_COMPLETED
    ordnum: str
    ordlin: str
    prtnum: str | None = None
    required_qty: int
    picked_qty: int
    picking_deadline: str
    completed_at: str


class ShippingSLACompleted(BaseModel, extra="allow"):

    exception_id: str
    type: str = SHIPPING_COMPLETED
    ordnum: str
    shipping_deadline: str
    lines_total: int
    lines_picked: int
    completed_at: str


# Agent scheduling
class AgentSchedule(BaseModel, extra="allow"):

    schedule_id: UUID = Field(default_factory=uuid4)

    type: str = "agent.schedule.goal"
    exception_id: str
    thread_id: str
    goal_id: str

    reason: str
    wakeup_at: AwareDatetime

    status: Literal[
        "PENDING",
        "RUNNING",
        "COMPLETED",
        "CANCELLED",
        "FAILED"
    ] = "PENDING"

    retry_count: int = 0
    max_retries: int = 3

    comments: list[str] = Field(default_factory=list)

    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )

class HumanDecision(BaseModel, extra="allow"):
    type: str = HUMAN_DECISION
    thread_id: str
    request_id: str     # the approval request this answers
    decisions: list[dict[str, Any]]

class ApprovalRequired(BaseModel, extra="allow"):
    type: str = APPROVAL_REQUIRED
    thread_id: str
    request_id: str
    action_requests: list[dict[str, Any]]