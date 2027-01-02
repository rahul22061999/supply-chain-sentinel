"""All fast api routes are defined here"""

from __future__ import annotations

from datetime import datetime
from typing import Literal, Annotated

from fastapi import APIRouter, Request, Query, status, HTTPException, Depends, params
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from .db import get_read_async_db
from .repository import (
    get_active_order_count,
    get_at_risk_order_count,
    get_order_shipped_count,
    get_order_breached_sla_count,
    get_order_throughput_by_hours
)

# api routes are defined here
app_router = APIRouter(prefix="/api/v1")

from logging import getLogger

logger = getLogger(__name__)



class MetricType(BaseModel):
    metric_type: Literal["active", "at-risk", "breached", "shipped", "throughput"]
    hours: int = 24

class OrderMetricsResponse(BaseModel):
    count: int =  Field(ge=0)

# throughput
class ThroughputResponse(BaseModel):
    hour: datetime
    received: int = Field(ge=0)
    shipped: int = Field(ge=0)

@app_router.get(
    "/metrics/overview",
    tags=["Metrics"],
    response_model=OrderMetricsResponse | list[ThroughputResponse],
    status_code=status.HTTP_200_OK,
)
async def overview(
        params: Annotated[MetricType, Query()],
        db: Annotated[AsyncSession, Depends(get_read_async_db)],
):
    """
        Retrieve order counts by metric type.

        - active: Unshipped orders with incomplete picking.
        - at-risk: Orders approaching SLA deadlines.
        - breached: Orders with breached SLAs.
        - shipped: Orders shipped within the previous N hours.
    """
    try:
        if params.metric_type.lower() == "active":
            active_orders = await get_active_order_count(db)
            return OrderMetricsResponse(count=active_orders)

        elif params.metric_type.lower() == "at-risk":
            at_risk_orders = await get_at_risk_order_count(db, params.hours)
            return OrderMetricsResponse(count=at_risk_orders)

        elif params.metric_type.lower() == "breached":
            breached_order_count = await get_order_breached_sla_count(db)
            return OrderMetricsResponse(count=breached_order_count)

        elif params.metric_type.lower() == "shipped":
            shipped_order_count = await get_order_shipped_count(db, hours=params.hours)
            return OrderMetricsResponse(count=shipped_order_count)

        elif params.metric_type.lower() == "throughput":
            order_throughput_count = await get_order_throughput_by_hours(db, params.hours)
            return [ThroughputResponse.model_validate(row) for row in order_throughput_count]

        else:
            raise HTTPException(
                status_code=status.HTTP_501_NOT_IMPLEMENTED,
                detail="Method Not Allowed",
            )

    except Exception as exc:
        logger.exception("Failed to fetch order metrics")

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to retrieve order metrics"
        ) from exc


