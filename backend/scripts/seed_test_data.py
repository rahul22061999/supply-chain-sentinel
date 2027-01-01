"""Fake WMS orders to test the Flink pipeline end to end.

Inserts orders, lines and picks into the wms tables that Flink's CDC source
reads, then shows what Flink wrote to wms.order_state and wms.sla_exceptions.
Every fake order number starts with FAKE, and `cleanup` removes all of them.

Run from the project root, with the Flink job running:

    .venv/bin/python -m backend.scripts.seed_test_data insert    # create the scenarios below
    .venv/bin/python -m backend.scripts.seed_test_data generate --orders 20   # random orders
    .venv/bin/python -m backend.scripts.seed_test_data progress  # pick / ship some open orders
    .venv/bin/python -m backend.scripts.seed_test_data status    # what Flink has written
    .venv/bin/python -m backend.scripts.seed_test_data cleanup   # delete all FAKE data

    .venv/bin/python -m backend.scripts.seed_test_data send-exceptions
        # one picking + one order SLA exception straight to Kafka, shaped like the
        # Flink job's messages, so consumers can be tested without waiting hours

Scenarios (deadlines count from when Flink first sees each order / line:
picking 4 hours, shipping 24 hours):

    FAKE0001  fully picked and shipped     -> shipped, no exceptions
    FAKE0002  fully picked, not shipped    -> SHIPPING_SLA_VIOLATION after 24 h
    FAKE0003  line 002: 6 of 10 picked     -> PICKING_SLA_VIOLATION for line 002 after 4 h
    FAKE0004  nothing picked               -> PICKING_SLA_VIOLATION for both lines after 4 h
    FAKE0005  created, then deleted        -> order_state row marked is_deleted
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import text

from backend.config import settings
from backend.server.db import get_async_db

S = settings.postgres.schema_name
PREFIX = "FAKE"
TZ = ZoneInfo("America/Los_Angeles")   # WMS dates are local warehouse time
WAIT_SECONDS = 60                      # how long to wait for Flink to catch up

# ordered quantity and picked quantity per line ("001", "002", ...)
SCENARIOS = {
    "FAKE0001": {"ordqty": [5, 3], "picked": [5, 3], "ship": True},
    "FAKE0002": {"ordqty": [4, 2], "picked": [4, 2]},
    "FAKE0003": {"ordqty": [4, 10], "picked": [4, 6]},
    "FAKE0004": {"ordqty": [6, 8], "picked": [0, 0]},
    "FAKE0005": {"ordqty": [2], "picked": [0], "delete": True},
}


# ---------------------------------------------------------------- helpers

async def _rows(db, sql: str, params: dict | None = None):
    return (await db.execute(text(sql), params or {})).all()


async def _reference_data(db) -> dict:
    """Existing warehouse, customer, items and pick header, so the foreign keys hold."""
    wh_id = (await db.execute(text(f"select wh_id from {S}.wh order by wh_id limit 1"))).scalar_one()
    customer = (await _rows(db, f"select cstnum, client_id from {S}.cstmst order by cstnum limit 1"))[0]
    items = await _rows(
        db, f"select prtnum, prt_client_id from {S}.prtmst where wh_id = :wh order by prtnum limit 10",
        {"wh": wh_id},
    )
    wrkref = (await db.execute(text(f"select wrkref from {S}.pckwrk_hdr order by wrkref limit 1"))).scalar_one()
    last_dtl = (await db.execute(
        text(f"select coalesce(max(wrkref_dtl), 0) from {S}.pckwrk_dtl where wrkref = :w"), {"w": wrkref}
    )).scalar_one()
    return {"wh_id": wh_id, "customer": customer, "items": items, "wrkref": wrkref, "next_dtl": last_dtl + 1000}


async def _order_state(db) -> dict[str, dict]:
    rows = await _rows(
        db, f"select ordnum, state, updated_at from {S}.order_state where ordnum like :p order by ordnum",
        {"p": f"{PREFIX}%"},
    )
    return {
        r.ordnum: {**(r.state if isinstance(r.state, dict) else json.loads(r.state)), "updated_at": r.updated_at}
        for r in rows
    }


async def _wait_for(db, done, what: str) -> bool:
    """Poll order_state until done(state) is true (Flink writes within a few seconds)."""
    for _ in range(WAIT_SECONDS):
        if done(await _order_state(db)):
            return True
        await asyncio.sleep(1)
    print(f"Flink hasn't written {what} after {WAIT_SECONDS}s. Is the job running? "
          f"(docker compose ps, Flink UI at http://localhost:8081)")
    return False


# ---------------------------------------------------------------- commands

async def insert() -> None:
    async with get_async_db() as db:
        existing = await _rows(db, f"select ordnum from {S}.ord where ordnum like :p", {"p": f"{PREFIX}%"})
        if existing:
            print(f"{len(existing)} {PREFIX} orders already exist; run `cleanup` first.")
            return

        ref = await _reference_data(db)
        cstnum, client_id = ref["customer"]
        now = datetime.now(TZ)
        fmt = "%Y-%m-%d %H:%M:%S"

        # Each step is its own transaction (commit), so Flink sees them in this order.

        # 1. orders and their lines
        orders, lines = [], []
        for n, (ordnum, sc) in enumerate(SCENARIOS.items()):
            orders.append({
                "ordnum": ordnum, "client_id": client_id, "wh_id": ref["wh_id"], "cstnum": cstnum,
                "ordtyp": "STANDARD", "entdte": now.strftime(fmt),
                "early_shpdte": (now + timedelta(days=1)).strftime("%Y-%m-%d 00:00:00"),
                "late_shpdte": (now + timedelta(days=2)).strftime("%Y-%m-%d 17:00:00"),
                "priority": 5,
            })
            for i, qty in enumerate(sc["ordqty"]):
                prtnum, prt_client_id = ref["items"][(n * 2 + i) % len(ref["items"])]
                lines.append({
                    "ordnum": ordnum, "client_id": client_id, "ordlin": f"{i + 1:03d}", "ordsln": "001",
                    "wh_id": ref["wh_id"], "prtnum": prtnum, "prt_client_id": prt_client_id, "ordqty": qty,
                })
        await db.execute(text(
            f"insert into {S}.ord (ordnum, client_id, wh_id, cstnum, ordtyp, entdte, early_shpdte, late_shpdte, priority) "
            "values (:ordnum, :client_id, :wh_id, :cstnum, :ordtyp, :entdte, :early_shpdte, :late_shpdte, :priority)"
        ), orders)
        await db.execute(text(
            f"insert into {S}.ord_line (ordnum, client_id, ordlin, ordsln, wh_id, prtnum, prt_client_id, ordqty, shpqty) "
            "values (:ordnum, :client_id, :ordlin, :ordsln, :wh_id, :prtnum, :prt_client_id, :ordqty, 0)"
        ), lines)
        await db.commit()
        print(f"1. created {len(orders)} orders with {len(lines)} lines")

        # 2. pick work for lines that get picked, starting at 0 picked
        picks, dtl = [], ref["next_dtl"]
        line_by_key = {(l["ordnum"], l["ordlin"]): l for l in lines}
        for ordnum, sc in SCENARIOS.items():
            for i, picked in enumerate(sc["picked"]):
                if picked:
                    line = line_by_key[(ordnum, f"{i + 1:03d}")]
                    picks.append({
                        "wrkref": ref["wrkref"], "wrkref_dtl": dtl, "wh_id": ref["wh_id"], "ordnum": ordnum,
                        "ordlin": line["ordlin"], "prtnum": line["prtnum"], "prt_client_id": line["prt_client_id"],
                        "pckqty": line["ordqty"], "picked": picked,
                    })
                    dtl += 1
        await db.execute(text(
            f"insert into {S}.pckwrk_dtl (wrkref, wrkref_dtl, wh_id, ordnum, ordlin, prtnum, prt_client_id, pckqty, appqty) "
            "values (:wrkref, :wrkref_dtl, :wh_id, :ordnum, :ordlin, :prtnum, :prt_client_id, :pckqty, 0)"
        ), [{k: v for k, v in p.items() if k != "picked"} for p in picks])
        await db.commit()
        print(f"2. created {len(picks)} pick rows (pick work header {ref['wrkref']})")

        # 3. picking happens: appqty goes up (an update, like a real pick confirmation)
        await db.execute(text(
            f"update {S}.pckwrk_dtl set appqty = :picked where wrkref = :wrkref and wrkref_dtl = :wrkref_dtl"
        ), [{"picked": p["picked"], "wrkref": p["wrkref"], "wrkref_dtl": p["wrkref_dtl"]} for p in picks])
        await db.commit()
        print("3. confirmed picks")

        # 4. ship, 5. delete
        for ordnum, sc in SCENARIOS.items():
            if sc.get("ship"):
                await db.execute(text(f"update {S}.ord set ship_date = :ts where ordnum = :o"),
                                 {"ts": datetime.now(TZ).replace(tzinfo=None, microsecond=0), "o": ordnum})
                await db.commit()
                print(f"4. shipped {ordnum}")
        for ordnum, sc in SCENARIOS.items():
            if sc.get("delete"):
                await db.execute(text(f"delete from {S}.ord_line where ordnum = :o"), {"o": ordnum})
                await db.execute(text(f"delete from {S}.ord where ordnum = :o"), {"o": ordnum})
                await db.commit()
                print(f"5. deleted {ordnum}")

        print("\nWaiting for Flink ...")
        shipped = [o for o, sc in SCENARIOS.items() if sc.get("ship")]
        deleted = [o for o, sc in SCENARIOS.items() if sc.get("delete")]
        await _wait_for(
            db,
            lambda st: set(SCENARIOS) <= set(st)
            and all((st[o].get("ord") or {}).get("is_shipped") for o in shipped)
            and all(st[o].get("is_deleted") for o in deleted),
            "all FAKE orders",
        )
    await status()


async def status() -> None:
    async with get_async_db() as db:
        state = await _order_state(db)
        exceptions = await _rows(
            db,
            f"select ordnum, ordlin, event_type, deadline, status, payload from {S}.sla_exceptions "
            "where ordnum like :p order by ordnum, ordlin nulls first, event_type",
            {"p": f"{PREFIX}%"},
        )

    print(f"\n{S}.order_state (written by Flink): {len(state)} FAKE orders")
    for ordnum, st in state.items():
        order = st.get("ord") or {}
        flags = "DELETED" if st.get("is_deleted") else ("shipped" if order.get("is_shipped") else "open")
        print(f"  {ordnum}  {flags:8} updated {st['updated_at']}   ship deadline {order.get('shipping_deadline', '-')}")
        for ordlin, line in sorted((st.get("ord_line") or {}).items()):
            print(f"      line {ordlin}  {line.get('prtnum')}  picked {line.get('picked_qty')}/{line.get('ordqty')}"
                  f"  {'done' if line.get('is_picked') else 'open'}   pick deadline {line.get('picking_deadline')}")

    print(f"\n{S}.sla_exceptions: {len(exceptions)} for FAKE orders")
    if not exceptions:
        print("  none yet: picking deadlines pass 4 h after insert, shipping deadlines 24 h")
    for r in exceptions:
        payload = r.payload if isinstance(r.payload, dict) else json.loads(r.payload)
        line = f" line {r.ordlin}" if r.ordlin else ""
        left = f", {payload.get('remaining_qty')} left to pick" if "remaining_qty" in payload else ""
        print(f"  {r.ordnum}{line}  {r.event_type}  deadline {r.deadline}  [{r.status}]{left}")


async def cleanup() -> None:
    async with get_async_db() as db:
        p = {"p": f"{PREFIX}%"}
        n_picks = (await db.execute(text(f"delete from {S}.pckwrk_dtl where ordnum like :p"), p)).rowcount
        n_lines = (await db.execute(text(f"delete from {S}.ord_line where ordnum like :p"), p)).rowcount
        n_orders = (await db.execute(text(f"delete from {S}.ord where ordnum like :p"), p)).rowcount
        await db.commit()
        print(f"deleted {n_orders} orders, {n_lines} lines, {n_picks} pick rows")

        # Flink marks each deleted order is_deleted in order_state; wait for that,
        # or it would write the rows back after they're removed below
        if n_orders:
            print("Waiting for Flink to process the deletes ...")
            await _wait_for(db, lambda st: all(s.get("is_deleted") for s in st.values()), "the deletes")

        n_state = (await db.execute(text(f"delete from {S}.order_state where ordnum like :p"), p)).rowcount
        n_exc = (await db.execute(text(f"delete from {S}.sla_exceptions where ordnum like :p"), p)).rowcount
        await db.commit()
        print(f"deleted {n_state} order_state rows, {n_exc} sla_exceptions rows")


# ---------------------------------------------------------------- random orders

# How generated orders start out, with their relative weights
ORDER_MIX = {"not started": 25, "picking": 35, "picked": 25, "shipped": 15}


async def _next_order_number(db) -> int:
    """First free FAKE number, also skipping numbers still in order_state / sla_exceptions."""
    used = await _rows(db, f"""
        select ordnum from {S}.ord where ordnum like :p
        union select ordnum from {S}.order_state where ordnum like :p
        union select ordnum from {S}.sla_exceptions where ordnum like :p""", {"p": f"{PREFIX}%"})
    numbers = [int(r.ordnum[len(PREFIX):]) for r in used if r.ordnum[len(PREFIX):].isdigit()]
    return max(numbers, default=0) + 1


async def _pick_header(db) -> tuple[str, int]:
    """An existing pick work header (pckwrk_dtl needs one) and its next free detail number."""
    wrkref = (await db.execute(text(f"select wrkref from {S}.pckwrk_hdr order by wrkref limit 1"))).scalar_one()
    last = (await db.execute(
        text(f"select coalesce(max(wrkref_dtl), 0) from {S}.pckwrk_dtl where wrkref = :w"), {"w": wrkref}
    )).scalar_one()
    return wrkref, last + 1


async def _insert_picks(db, picks: list[dict]) -> None:
    if picks:
        await db.execute(text(
            f"insert into {S}.pckwrk_dtl (wrkref, wrkref_dtl, wh_id, ordnum, ordlin, prtnum, prt_client_id, pckqty, appqty) "
            "values (:wrkref, :wrkref_dtl, :wh_id, :ordnum, :ordlin, :prtnum, :prt_client_id, :pckqty, 0)"
        ), picks)


async def _set_picked(db, updates: list[dict]) -> None:
    """Confirm picks: appqty goes up, an UPDATE like a real pick confirmation."""
    if updates:
        await db.execute(text(
            f"update {S}.pckwrk_dtl set appqty = :appqty where wrkref = :wrkref and wrkref_dtl = :wrkref_dtl"
        ), updates)


async def _ship(db, ordnums: list[str]) -> None:
    for ordnum in ordnums:
        await db.execute(text(f"update {S}.ord set ship_date = :ts where ordnum = :o"),
                         {"ts": datetime.now(TZ).replace(tzinfo=None, microsecond=0), "o": ordnum})


async def generate(count: int, seed: int | None) -> None:
    """Insert `count` random orders (1-4 lines each, real customers and items) in a mix of states."""
    rng = random.Random(seed)
    async with get_async_db() as db:
        wh_id = (await db.execute(text(f"select wh_id from {S}.wh order by wh_id limit 1"))).scalar_one()
        customers = await _rows(db, f"select cstnum, client_id from {S}.cstmst order by cstnum")
        items = await _rows(db, f"select prtnum, prt_client_id from {S}.prtmst where wh_id = :wh order by prtnum",
                            {"wh": wh_id})
        start = await _next_order_number(db)
        wrkref, next_dtl = await _pick_header(db)
        now = datetime.now(TZ)
        fmt = "%Y-%m-%d %H:%M:%S"

        orders, lines, picks, picked, to_ship, plan = [], [], [], [], [], {}
        for k in range(count):
            ordnum = f"{PREFIX}{start + k:04d}"
            kind = rng.choices(list(ORDER_MIX), weights=list(ORDER_MIX.values()))[0]
            cstnum, client_id = rng.choice(customers)
            orders.append({
                "ordnum": ordnum, "client_id": client_id, "wh_id": wh_id, "cstnum": cstnum,
                "ordtyp": rng.choice(["STANDARD", "STANDARD", "RUSH"]), "entdte": now.strftime(fmt),
                "early_shpdte": (now + timedelta(days=1)).strftime("%Y-%m-%d 00:00:00"),
                "late_shpdte": (now + timedelta(days=2)).strftime("%Y-%m-%d 17:00:00"),
                "priority": rng.randint(1, 9),
            })

            order_lines = []
            for i, (prtnum, prt_client_id) in enumerate(rng.sample(items, k=rng.randint(1, 4))):
                qty = rng.randint(1, 20)
                done = {"not started": 0, "picked": qty, "shipped": qty}.get(kind, rng.choice([0, rng.randint(0, qty), qty]))
                order_lines.append({
                    "ordnum": ordnum, "client_id": client_id, "ordlin": f"{i + 1:03d}", "ordsln": "001",
                    "wh_id": wh_id, "prtnum": prtnum, "prt_client_id": prt_client_id, "ordqty": qty, "done": done,
                })
            if kind == "picking" and all(l["done"] == l["ordqty"] for l in order_lines):
                order_lines[0]["done"] = order_lines[0]["ordqty"] - 1   # "picking" keeps a line open

            for line in order_lines:
                lines.append({key: v for key, v in line.items() if key != "done"})
                if line["done"] or kind == "picking":
                    pick = {"wrkref": wrkref, "wrkref_dtl": next_dtl, "wh_id": wh_id, "ordnum": ordnum,
                            "ordlin": line["ordlin"], "prtnum": line["prtnum"],
                            "prt_client_id": line["prt_client_id"], "pckqty": line["ordqty"]}
                    picks.append(pick)
                    if line["done"]:
                        picked.append({"wrkref": wrkref, "wrkref_dtl": next_dtl, "appqty": line["done"]})
                    next_dtl += 1
            if kind == "shipped":
                to_ship.append(ordnum)
            plan[ordnum] = (kind, [(l["ordlin"], l["done"], l["ordqty"]) for l in order_lines])

        # each step is its own transaction, so Flink sees them in this order
        await db.execute(text(
            f"insert into {S}.ord (ordnum, client_id, wh_id, cstnum, ordtyp, entdte, early_shpdte, late_shpdte, priority) "
            "values (:ordnum, :client_id, :wh_id, :cstnum, :ordtyp, :entdte, :early_shpdte, :late_shpdte, :priority)"
        ), orders)
        await db.execute(text(
            f"insert into {S}.ord_line (ordnum, client_id, ordlin, ordsln, wh_id, prtnum, prt_client_id, ordqty, shpqty) "
            "values (:ordnum, :client_id, :ordlin, :ordsln, :wh_id, :prtnum, :prt_client_id, :ordqty, 0)"
        ), lines)
        await db.commit()
        await _insert_picks(db, picks); await db.commit()
        await _set_picked(db, picked); await db.commit()
        await _ship(db, to_ship); await db.commit()
        print(f"inserted {len(orders)} orders, {len(lines)} lines, {len(picks)} pick rows "
              f"({len(picked)} picked, {len(to_ship)} orders shipped)\n")

        print("Waiting for Flink ...")
        await _wait_for(
            db,
            lambda st: set(plan) <= set(st) and all((st[o].get("ord") or {}).get("is_shipped") for o in to_ship),
            "the new orders",
        )
        state = await _order_state(db)

    for ordnum, (kind, order_lines) in plan.items():
        st = state.get(ordnum, {})
        lines_text = ", ".join(f"{ordlin} {done}/{qty}" for ordlin, done, qty in order_lines)
        deadline = (st.get("ord") or {}).get("shipping_deadline", "-")
        print(f"  {ordnum}  {kind:12} lines {lines_text:30} ship deadline {deadline}")
    print("\nOpen lines get a PICKING_SLA_VIOLATION 4 h after insert, unshipped orders a "
          "SHIPPING_SLA_VIOLATION after 24 h. Run `progress` to move them along.")


async def progress(seed: int | None) -> None:
    """One round of warehouse activity on the open FAKE orders: release pick work,
    confirm picks (UPDATE appqty) and ship fully picked orders."""
    rng = random.Random(seed)
    async with get_async_db() as db:
        p = {"p": f"{PREFIX}%"}
        lines = await _rows(db, f"""
            select l.ordnum, l.ordlin, l.ordqty, l.prtnum, l.prt_client_id, l.wh_id
            from {S}.ord_line l join {S}.ord o on o.ordnum = l.ordnum and o.client_id = l.client_id
            where o.ordnum like :p and o.ship_date is null order by l.ordnum, l.ordlin""", p)
        picks = {(r.ordnum, r.ordlin): r for r in await _rows(
            db, f"select wrkref, wrkref_dtl, ordnum, ordlin, pckqty, appqty from {S}.pckwrk_dtl where ordnum like :p", p)}
        if not lines:
            print("No open FAKE orders; run `generate` first.")
            return

        wrkref, next_dtl = await _pick_header(db)
        new_picks, updates, changes = [], [], []
        picked_total = {}                                  # (ordnum, ordlin) -> picked after this round
        for line in lines:
            key = (line.ordnum, line.ordlin)
            pick = picks.get(key)
            done = pick.appqty if pick else 0
            if pick is None:
                if rng.random() < 0.5:                     # pick work released for this line
                    new_picks.append({"wrkref": wrkref, "wrkref_dtl": next_dtl, "wh_id": line.wh_id,
                                      "ordnum": line.ordnum, "ordlin": line.ordlin, "prtnum": line.prtnum,
                                      "prt_client_id": line.prt_client_id, "pckqty": line.ordqty})
                    if rng.random() < 0.6:                 # ... and some of it picked straight away
                        done = rng.randint(1, line.ordqty)
                        updates.append({"wrkref": wrkref, "wrkref_dtl": next_dtl, "appqty": done})
                        changes.append(f"{line.ordnum} line {line.ordlin}: picking started, {done}/{line.ordqty}")
                    else:
                        changes.append(f"{line.ordnum} line {line.ordlin}: pick work released")
                    next_dtl += 1
            elif done < pick.pckqty and rng.random() < 0.7:
                new_done = rng.randint(done + 1, pick.pckqty)
                updates.append({"wrkref": pick.wrkref, "wrkref_dtl": pick.wrkref_dtl, "appqty": new_done})
                changes.append(f"{line.ordnum} line {line.ordlin}: picked {done} -> {new_done}/{pick.pckqty}")
                done = new_done
            picked_total[key] = done

        by_order = {}
        for line in lines:
            by_order.setdefault(line.ordnum, []).append(picked_total[(line.ordnum, line.ordlin)] >= line.ordqty)
        to_ship = [o for o, picked in by_order.items() if all(picked) and rng.random() < 0.5]
        changes += [f"{o}: shipped" for o in to_ship]

        await _insert_picks(db, new_picks); await db.commit()
        await _set_picked(db, updates); await db.commit()
        await _ship(db, to_ship); await db.commit()

        if not changes:
            print("Nothing changed this round; run it again.")
            return
        print(f"{len(changes)} changes:")
        for change in changes:
            print("  " + change)

        # Flink only tracks lines it has seen; wait until its order_state matches what was written
        touched = {change.split()[0].rstrip(":") for change in changes}    # changed order numbers
        def caught_up(st):
            for ordnum in touched:
                s = st.get(ordnum) or {}
                if ordnum in to_ship:
                    if not (s.get("ord") or {}).get("is_shipped"):
                        return False
                    continue
                for (o, ordlin), done in picked_total.items():
                    line = (s.get("ord_line") or {}).get(ordlin)
                    if o == ordnum and line is not None and line.get("picked_qty") != done:
                        return False
            return True
        print("\nWaiting for Flink ...")
        if await _wait_for(db, caught_up, "these changes"):
            print("Flink has updated order_state; `status` shows the details.")


# Same topic names as the Flink job's defaults (flink/src/configuration.py)
PICKING_EXCEPTIONS_TOPIC = "picking-exceptions"
ORDER_EXCEPTIONS_TOPIC = "order-exceptions"


async def send_exceptions() -> None:
    """Publish one picking and one order SLA exception to Kafka, shaped exactly like
    the Flink job's messages. Uses the current state of FAKE0003 (an open line) and
    FAKE0002 (picked, not shipped); the deadline is now, so the exception_ids differ
    from the real violations Flink sends later. Kafka only: wms.sla_exceptions is untouched."""
    from aiokafka import AIOKafkaProducer

    pick_order, ship_order = "FAKE0003", "FAKE0002"
    async with get_async_db() as db:
        state = await _order_state(db)
    if pick_order not in state or ship_order not in state:
        print(f"{pick_order} / {ship_order} not in order_state; run `insert` first.")
        return

    deadline = datetime.now(TZ).replace(microsecond=0)
    deadline_ms = int(deadline.timestamp() * 1000)
    deadline_text = deadline.strftime("%Y-%m-%d %H:%M:%S")

    open_lines = [(n, line) for n, line in sorted(state[pick_order]["ord_line"].items()) if not line["is_picked"]]
    if not open_lines:
        print(f"{pick_order} has no unpicked line left.")
        return
    ordlin, line = open_lines[0]
    picking = {
        "exception_id": f"{pick_order}:{ordlin}:PICKING_SLA_VIOLATION:{deadline_ms}",
        "type": "PICKING_SLA_VIOLATION",
        "ordnum": pick_order,
        "ordlin": ordlin,
        "prtnum": line["prtnum"],
        "required_qty": line["ordqty"],
        "picked_qty": line["picked_qty"],
        "remaining_qty": line["ordqty"] - line["picked_qty"],
        "picking_deadline": deadline_text,
    }

    lines = state[ship_order]["ord_line"].values()
    lines_total, lines_picked = len(lines), sum(1 for line in lines if line["is_picked"])
    order = {
        "exception_id": f"{ship_order}::SHIPPING_SLA_VIOLATION:{deadline_ms}",
        "type": "SHIPPING_SLA_VIOLATION",
        "ordnum": ship_order,
        "shipping_deadline": deadline_text,
        "lines_total": lines_total,
        "lines_picked": lines_picked,
        "fully_picked": lines_total > 0 and lines_picked == lines_total,
    }

    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka.bootstrap_servers,
        security_protocol=settings.kafka.security_protocol,
        client_id="impact-tracer-test-data",
        value_serializer=lambda value: json.dumps(value).encode(),
    )
    await producer.start()
    try:
        await producer.send_and_wait(PICKING_EXCEPTIONS_TOPIC, picking)
        await producer.send_and_wait(ORDER_EXCEPTIONS_TOPIC, order)
    finally:
        await producer.stop()

    print(f"sent to {PICKING_EXCEPTIONS_TOPIC}:\n  {json.dumps(picking)}")
    print(f"sent to {ORDER_EXCEPTIONS_TOPIC}:\n  {json.dumps(order)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["insert", "generate", "progress", "status", "cleanup", "send-exceptions"])
    parser.add_argument("--orders", type=int, default=10, help="generate: how many orders (default 10)")
    parser.add_argument("--seed", type=int, help="generate / progress: repeat the same random choices")
    args = parser.parse_args()
    asyncio.run({
        "insert": insert,
        "generate": lambda: generate(args.orders, args.seed),
        "progress": lambda: progress(args.seed),
        "status": status,
        "cleanup": cleanup,
        "send-exceptions": send_exceptions,
    }[args.command]())


if __name__ == "__main__":
    main()
