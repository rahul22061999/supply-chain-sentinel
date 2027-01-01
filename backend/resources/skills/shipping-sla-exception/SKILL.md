---
name: shipping-sla-exception
description: Investigate a SHIPPING SLA exception (an order not shipped by its shipping deadline) by walking the WMS shipping tables (shipment lines, shipment, carrier move, trailer, carrier cutoff) with a ReAct loop, find what is holding the order and when it can ship, and schedule a follow-up goal. Use for events of type shipping.sla.exception.
---

# Shipping SLA exception

An order was not shipped by its shipping deadline. You know the order (`ordnum`),
the deadline, and how many of its lines were picked (`lines_picked` of
`lines_total`, `fully_picked`). Find out **what is holding it**, **when it can
realistically ship**, and **what happens next**.

## Method: ReAct

Repeat until the evidence supports a root cause, or about 8 queries:

1. **Thought**: what you need to know next, and why.
2. **Action**: one read-only `SELECT` with the SQL tool, filtered to this order,
   its shipments or its carrier.
3. **Observation**: what the rows show, in one or two lines.

Every table is in the `wms` schema. Replace `<ordnum>`, `<ship_id>`, `<carcod>`
and the like with the real values.

**Branch on `fully_picked` first:**
- **`false`:** picking is the blocker. Find the open lines (step 2), then use the
  picking-sla-exception skill's steps for the worst one. Check `wms.sla_exceptions`
  first: that line may already have a picking exception with a cause.
- **`true`:** everything is picked, so the hold-up is downstream, in staging,
  loading, the trailer or the carrier. Go through steps 3-5.

## Tables

| Table | What it tells you | Key columns |
|---|---|---|
| `ord` | the order | `ordnum`, `ordtyp`, `priority`, `early_shpdte`, `late_shpdte`, `ship_date` (null = not shipped) |
| `ord_line` | its lines | `ordlin`, `prtnum`, `ordqty`, `shpqty`, `rsncod` |
| `pckwrk_dtl` | picked quantity per line | `ordnum`, `ordlin`, `pckqty`, `appqty` |
| `shipment_line` | each line's progress to the dock | `ship_line_id`, `ship_id`, `ordnum`, `ordlin`, `linsts` (PENDING / ALLOCATED / RELEASED / PICKED / STAGED), `linqty`, `pckqty`, `stgqty`, `shpqty` |
| `shipment` | the shipment | `ship_id`, `shpsts` (PLANNED / IN_PROCESS / READY / LOADING), `carcod`, `srvlvl`, `late_shpdte`, `dock_stoloc`, `car_move_id` |
| `car_move` | the carrier pickup | `car_move_id`, `carcod`, `trlr_id`, `sched_dispatch_dte`, `act_dispatch_dte`, `move_stat` (PLANNED / LOADING) |
| `trlr` | the trailer | `trlr_id`, `trlr_num`, `trlr_stat` (EXPECTED / AT_DOOR / CHECKED_IN / DISPATCHED), `dock_stoloc`, `carcod` |
| `carhdr` | carriers | `carcod`, `carnam`, `srvlvl` |
| `uc_carrier_cutoff` | daily cutoff per carrier | `carcod`, `dow` (day of week), `cutoff_time`, `stage_buffer_min`, `dock_stoloc` |
| `sla_exceptions` | other exceptions on the order | `ordnum`, `ordlin`, `event_type`, `deadline`, `status` |
| `order_state` | the pipeline's view of the order | `state` (JSON: `ord.is_shipped`, `ord_line.<ordlin>.picked_qty` / `is_picked`) |

## Steps

**1. Has it shipped since?**
```sql
select ordtyp, priority, early_shpdte, late_shpdte, ship_date
from wms.ord where ordnum = '<ordnum>';
```
- `ship_date` set: it shipped late. Find the delay (steps 3-5, lighter) and skip the follow-up goal.
- Compare `late_shpdte` with the shipping deadline. If the customer's latest ship date is still ahead, the impact is smaller.

**2. Line by line, how far did each get?**
```sql
select l.ordlin, l.ordqty,
       (select coalesce(sum(d.appqty), 0) from wms.pckwrk_dtl d
        where d.ordnum = l.ordnum and d.ordlin = l.ordlin) as picked,
       sl.linsts, sl.pckqty, sl.stgqty, sl.shpqty, sl.ship_id
from wms.ord_line l
left join wms.shipment_line sl on sl.ordnum = l.ordnum and sl.ordlin = l.ordlin
where l.ordnum = '<ordnum>'
order by l.ordlin;
```
- Lines `PENDING` / `ALLOCATED` / `RELEASED`, or `picked < ordqty`: picking isn't done (the `fully_picked = false` branch).
- All `PICKED` but not `STAGED`: picked, but not moved to the dock.
- All `STAGED`: waiting at the dock to be loaded. Go to step 3.

**3. The shipment and its carrier pickup.**
```sql
select s.ship_id, s.shpsts, s.carcod, s.srvlvl, s.late_shpdte, s.dock_stoloc,
       m.car_move_id, m.move_stat, m.sched_dispatch_dte, m.act_dispatch_dte, m.trlr_id
from wms.shipment s
left join wms.car_move m on m.car_move_id = s.car_move_id
where s.ship_id in (select ship_id from wms.shipment_line where ordnum = '<ordnum>');
```
- `shpsts = 'PLANNED'` with no `car_move_id`: the shipment was never assigned to a carrier pickup.
- `sched_dispatch_dte` after the shipping deadline: the pickup itself was planned too late.
- `move_stat = 'LOADING'`, and `act_dispatch_dte` empty long after `sched_dispatch_dte`: loading has stalled.

**4. The trailer.**
```sql
select trlr_id, trlr_num, trlr_typ, trlr_stat, dock_stoloc, carcod
from wms.trlr where trlr_id = '<trlr_id>';
```
- `EXPECTED`: the trailer hasn't arrived, so the carrier is late.
- `CHECKED_IN` but not `AT_DOOR`: it's in the yard and needs a door.
- `AT_DOOR` with the shipment still not loading: the loading crew or the dock is the bottleneck.
- `DISPATCHED` while the order is not shipped: the trailer left without it. Check whether the lines were staged in time (step 2).

**5. Carrier cutoff: can it still go today?**
```sql
select dow, cutoff_time, stage_buffer_min, dock_stoloc
from wms.uc_carrier_cutoff where carcod = '<carcod>' order by dow;
```
Staging has to be done `stage_buffer_min` minutes before `cutoff_time`. If today's cutoff has passed, the next realistic ship time is the next day's cutoff. `dow` is the day of week; if its numbering matters, check it against a known date before relying on it.

**6. Context.** Other open exceptions on the order often explain this one:
```sql
select ordlin, event_type, deadline, status from wms.sla_exceptions
where ordnum = '<ordnum>' order by deadline;
```

## Likely causes

| What you found | Root cause |
|---|---|
| Lines not fully picked (often with earlier picking exceptions) | picking delay; name the line and its cause |
| Picked, but not staged | not moved to the dock |
| Staged, shipment `PLANNED`, no carrier move | not assigned to a carrier pickup |
| Carrier pickup scheduled after the deadline | pickup planned too late |
| Trailer `EXPECTED` | carrier late; trailer not arrived |
| Trailer `CHECKED_IN`, not at a door | no dock door assigned |
| `AT_DOOR` / `LOADING`, stalled | loading delay |
| Trailer `DISPATCHED` without the order | missed the trailer; staged too late for the cutoff |
| `ship_date` now set | shipped late; report the delay |

## Follow-up goal

If the order still hasn't shipped, schedule one goal on this thread:
- **Condition:** order `<ordnum>` shipped (`ord.ship_date` is not null).
- **Wake-up time:** just after the next realistic dispatch (`sched_dispatch_dte`, or the next carrier cutoff), or in about an hour if neither is known.
- **Reason:** what is holding it and the action that should clear it, for example "trailer T123 EXPECTED, carrier late; dock to load on arrival".

No goal is needed if it has shipped, or the order was cancelled or deleted.

## Output

Use the sections from your instructions: Summary, Root cause, Evidence, Impact,
Recommended actions, Follow-up. Under Impact, say when the order can realistically
ship and whether that misses the customer's `late_shpdte`.
