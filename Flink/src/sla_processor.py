from __future__ import annotations

from pydantic import BaseModel, Field

from pyflink.common import Types
from pyflink.common.time import Time
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import (
    ValueStateDescriptor,
    MapStateDescriptor,
    StateTtlConfig,
)


HOUR_MS = 60 * 60 * 1000


# state to achieve and monitor
# {
#     "SO400100": {
#         "ord": {
#             "is_shipped": false,
#             "shipping_deadline": 1800259200000
#         },
#         "ord_line": {
#             "001": {
#                 "prtnum": "P10032",
#                 "ordqty": 3,
#                 "picked_qty": 3,
#                 "is_picked": true,
#                 "picking_deadline": 1800072000000
#             },
#             "002": {
#                 "prtnum": "P10030",
#                 "ordqty": 18,
#                 "picked_qty": 10,
#                 "is_picked": false,
#                 "picking_deadline": 1800072000000
#             }
#         }
#     }
# }

class StageSLA(BaseModel):
    deadline_hours: int = Field(gt=0)

class OrderSLA(BaseModel):
    picking: StageSLA
    shipping: StageSLA

class SLAConfig(BaseModel):
    order_sla: OrderSLA
    # State for an order expires this long after its last write, so finished or
    # abandoned orders don't stay in memory forever. Keep it longer than the
    # shipping deadline, or state could expire before its timer fires.
    state_ttl_hours: int = Field(default=7 * 24, gt=0)


class OrderSLAProcessor(KeyedProcessFunction):

    def __init__(self, config: SLAConfig):
        self.config = config
        self.ord = None
        self.ord_line = None

    def open(self, ctx):
        # Initialize access to Flink-managed state

        ttl = StateTtlConfig.new_builder(
            Time.hours(self.config.state_ttl_hours)
        ).build()

        # order level state
        ord_descriptor = ValueStateDescriptor(
            "ord",
            Types.PICKLED_BYTE_ARRAY()
        )
        ord_descriptor.enable_time_to_live(ttl)
        self.ord = ctx.get_state(ord_descriptor)

        # ord_line level state
        ord_line_descriptor = MapStateDescriptor(
            "ord_line",
            Types.STRING(),
            Types.PICKLED_BYTE_ARRAY()
        )
        ord_line_descriptor.enable_time_to_live(ttl)
        self.ord_line = ctx.get_map_state(ord_line_descriptor)

    def process_element(self, event, ctx):
        # Applies one CDC change to the order's state and yields an
        # ORDER_STATE_UPDATED snapshot whenever that state actually changed.

        table = event["table"]
        op = event["op"]

        before = event["before"] or {}
        after = event["after"] or {}

        timer_service = ctx.timer_service()
        now = timer_service.current_processing_time()

        if op not in {"c", "u", "d"}: return

        order = self.ord.value()

        # ord table
        if table == "ord":

            if op == "d":
                self.ord.clear()
                self.ord_line.clear()
                yield self.get_order_snapshot(ctx, is_deleted=True)
                return

            previous = dict(order) if order is not None else None
            is_shipped = after["ship_date"] is not None

            # Create order state and register shipping timer
            if order is None:

                deadline = (
                    now
                    + self.config.order_sla.shipping.deadline_hours
                    * HOUR_MS
                )

                order = {
                    "is_shipped": is_shipped,
                    "shipping_deadline": deadline
                }

                # start timer on the ord ship SLA (not needed if already shipped)
                if not is_shipped:
                    timer_service.register_processing_time_timer(
                        deadline
                    )

            # Update order without resetting deadline
            else:
                order["is_shipped"] = is_shipped

            # Other ord columns are not tracked; nothing to do if this state is unchanged
            if order == previous:
                return

            self.ord.update(order)

            # Emitted before the lines are dropped below, so order_state keeps the final line state
            yield self.get_order_snapshot(ctx)

            # Shipped: the order is done, so drop its lines and cancel all its timers
            if order["is_shipped"]:
                deadlines = {order["shipping_deadline"]}
                deadlines.update(
                    line["picking_deadline"] for line in self.ord_line.values()
                )
                self.ord_line.clear()

                for deadline in deadlines:
                    timer_service.delete_processing_time_timer(deadline)

            return

        # Lines and picks of a shipped order are no longer tracked; without this,
        # a late line update would start a new picking timer for a shipped order.
        if order is not None and order["is_shipped"]:
            return

        # ord_line table
        if table == "ord_line":

            if op == "d":
                line_id = str(before["ordlin"])
                line = self.ord_line.get(line_id)

                if line is not None:
                    self.ord_line.remove(line_id)
                    self._release_timer(timer_service, line["picking_deadline"])
                    yield self.get_order_snapshot(ctx)
                return

            line_id = str(after["ordlin"])
            line = self.ord_line.get(line_id)
            previous = dict(line) if line is not None else None

            # Create line state with its picking deadline
            if line is None:

                deadline = (
                    now
                    + self.config.order_sla.picking.deadline_hours
                    * HOUR_MS
                )

                line = {
                    "picked_qty": 0,
                    "picking_deadline": deadline
                }

            # Refresh only required fields (deadline is never reset)
            line["prtnum"] = after["prtnum"]
            line["ordqty"] = after["ordqty"]
            line["is_picked"] = line["picked_qty"] >= line["ordqty"]

            # Other ord_line columns are not tracked; nothing to do if this line is unchanged
            if line == previous:
                return

            self.ord_line.put(line_id, line)
            self._sync_line_timer(timer_service, line, now)
            yield self.get_order_snapshot(ctx)

        # pckwrk_dtl updates ord_line quantities
        elif table == "pckwrk_dtl" and op in ("c", "u"):

            line_id = str(after["ordlin"])
            line = self.ord_line.get(line_id)

            if line is None:
                return

            # Calculate newly picked quantity
            delta = (
                    after["appqty"] - before.get("appqty", 0) # eg 10 appqty after, before 0 units or 3 units, 0 or 7
            )

            # Other pckwrk_dtl columns changed, picked quantity did not
            if delta == 0:
                return

            line["picked_qty"] += delta

            # Mark line picked when required quantity is met
            line["is_picked"] = line["picked_qty"] >= line["ordqty"]

            self.ord_line.put(line_id, line)
            self._sync_line_timer(timer_service, line, now)
            yield self.get_order_snapshot(ctx)

    def _sync_line_timer(self, timer_service, line, now):
        """Cancel the line's picking timer once picked; (re)register it while not picked.

        Registering the same timer twice is a no-op in Flink. A deadline already in
        the past is not re-registered, so a late line is not reported twice.
        """
        if line["is_picked"]:
            self._release_timer(timer_service, line["picking_deadline"])

        elif line["picking_deadline"] > now:
            timer_service.register_processing_time_timer(line["picking_deadline"])

    def _release_timer(self, timer_service, timestamp):
        """Delete a timer unless another pending deadline of this order still uses it.

        Flink keeps one timer per order and timestamp, so lines created in the same
        millisecond share a timer: deleting it for one picked line would silently
        cancel the violation check for the others.
        """
        order = self.ord.value()

        if (
                order is not None
                and not order["is_shipped"]
                and order["shipping_deadline"] == timestamp
        ):
            return

        for line in self.ord_line.values():
            if not line["is_picked"] and line["picking_deadline"] == timestamp:
                return

        timer_service.delete_processing_time_timer(timestamp)

    def on_timer(self, timestamp, ctx):
        # Read and manipulate state when a timer expires

        ordnum = ctx.get_current_key()
        order = self.ord.value()

        # shipping SLA emit event (no ord state: the order row was never seen,
        # so there is no shipping deadline, but its lines are still checked below)
        if (
                order is not None
                and timestamp == order["shipping_deadline"]
                and not order["is_shipped"]
        ):
            yield {
                "ordnum": ordnum,
                "event": "SHIPPING_SLA_VIOLATION",
                "deadline": timestamp
            }

        # picking SLA emit event
        for ordlin, line in self.ord_line.items():

            if line["picking_deadline"] != timestamp:
                continue

            if line["is_picked"]:
                continue

            # if line is not picked then flag it
            yield {
                "ordnum": ordnum,
                "ordlin": ordlin,
                "event": "PICKING_SLA_VIOLATION",
                "required_qty": line["ordqty"],
                "picked_qty": line["picked_qty"],
                "remaining_qty": (
                        line["ordqty"] - line["picked_qty"]
                ),
                "deadline": timestamp
            }

    def get_order_snapshot(self, ctx, is_deleted=False):
        # this function is to emit order state
        return {
            "event": "ORDER_STATE_UPDATED",
            "ordnum": ctx.get_current_key(),
            "ord": self.ord.value(),
            "ord_line": dict(self.ord_line.items()),
            "is_deleted": is_deleted,
            "updated_at": (
                ctx.timer_service().current_processing_time()
            )
        }
