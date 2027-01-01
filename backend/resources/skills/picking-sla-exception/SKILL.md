---
name: picking-sla-exception
description: Investigate a PICKING SLA exception (an order line not fully picked by its picking deadline) by walking the WMS picking tables with a ReAct loop, find the root cause, its impact on the shipment, and schedule a follow-up goal. Use for events of type picking.sla.exception.
---

# Picking SLA exception

An order line was not fully picked by its picking deadline. You know the order
(`ordnum`), line (`ordlin`), item (`prtnum`), required, picked and remaining
quantities, and the deadline. Find out **why**, **what it affects**, and **what
happens next**.

## Method: ReAct

Repeat until the evidence supports a root cause, or about 8 queries:

1. **Thought**: what you need to know next, and why.
2. **Action**: one read-only `SELECT` with the SQL tool, filtered to this order,
   line, item or location.
3. **Observation**: what the rows show, in one or two lines.

Follow the steps below in order, but skip a step once an earlier one has explained
the delay, and dig deeper where a step shows something unusual. Every table is in
the `wms` schema. Replace `<ordnum>`, `<ordlin>`, `<prtnum>` and the like with the
real values.

## Tables

| Table | What it tells you | Key columns |
|---|---|---|
| `ord_line` | what was ordered | `ordnum`, `ordlin`, `prtnum`, `ordqty`, `shpqty`, `rsncod` |
| `pckwrk_dtl` | pick work for the line (one row per pick) | `wrkref`, `ordnum`, `ordlin`, `pckqty` (to pick), `appqty` (picked), `ship_line_id`, `dtlnum` |
| `pckwrk_hdr` | the pick task | `wrkref`, `wrktyp` (PICK / REPLEN), `wrkstat` (RELEASED / IN_PROGRESS / SHORT), `srcloc`, `schbat`, `rls_dte`, `ship_id` |
| `pckbat` | the pick batch (wave) | `schbat`, `batsts` (PLANNED / RELEASED / COMPLETE), `pln_rls_dte`, `act_rls_dte`, `carcod` |
| `wrkque` | the work queue a picker takes tasks from | `ref_typ` = 'PCKWRK', `ref_id` = `wrkref`, `oprcod`, `wrkstat` (PENDING / ACKNOWLEDGED / IN_PROGRESS), `pri`, `crt_dte`, `ack_dte`, `ack_usr` |
| `invsum` | stock of the item per location | `stoloc`, `prtnum`, `untqty` (on hand), `comqty` (committed), `pndqty` (pending) |
| `invdtl` | individual inventory | `dtlnum`, `subnum`, `prtnum`, `untqty`, `invsts` (AVAIL / HOLD / DAMAGE / QUARANTINE) |
| `invsub` / `invlod` | containers and loads, which give the location | `invsub.subnum` → `lodnum`; `invlod.lodnum` → `stoloc` |
| `invhld` | holds on inventory | `dtlnum` / `subnum` / `lodnum`, `hldcod`, `hld_dte`, `expected_rls_dte`, `comments` |
| `locmst` | the pick location | `stoloc`, `locsts`, `useflg`, `pckflg` (pickable) |
| `rsncod` | reason codes | `rsncod`, `rsntyp`, `rsndsc` (SHRT01/SHRT02 short, RPB01-RPB04 replenishment blocked, QCHOLD/CUSTHLD/RECALL holds) |
| `shipment_line`, `shipment` | the shipment the line belongs to | `ship_line_id`, `ship_id`, `linsts`, `shpsts`, `carcod`, `late_shpdte` |
| `uc_carrier_cutoff` | carrier cutoff times | `carcod`, `dow` (day of week), `cutoff_time`, `stage_buffer_min` |

## Steps

**1. Where does the line stand now?** It may have been picked since the deadline.
```sql
select l.ordqty, l.shpqty, l.rsncod,
       coalesce(sum(d.pckqty), 0) as to_pick, coalesce(sum(d.appqty), 0) as picked, count(d.wrkref) as picks
from wms.ord_line l
left join wms.pckwrk_dtl d on d.ordnum = l.ordnum and d.ordlin = l.ordlin
where l.ordnum = '<ordnum>' and l.ordlin = '<ordlin>'
group by l.ordqty, l.shpqty, l.rsncod;
```
- `picked >= ordqty`: picked, but late. The cause is the delay; still find it (steps 2-3), lighter.
- `picks = 0`: no pick work exists yet. Go to step 2's "no pick work" case.
- `rsncod` set: look it up in `rsncod`; a SHRT code points straight at step 4.

**2. Was the pick work released, and when?**
```sql
select h.wrkref, h.wrktyp, h.wrkstat, h.srcloc, h.rls_dte, h.schbat,
       b.batsts, b.pln_rls_dte, b.act_rls_dte
from wms.pckwrk_dtl d
join wms.pckwrk_hdr h on h.wrkref = d.wrkref
left join wms.pckbat b on b.schbat = h.schbat
where d.ordnum = '<ordnum>' and d.ordlin = '<ordlin>';
```
- Batch `PLANNED`, or `act_rls_dte` after `pln_rls_dte` / after the deadline: the wave was released late.
- `wrkstat = 'SHORT'`: the picker couldn't find enough stock. Go to step 4.
- **No pick work:** check the shipment line's status (`select linsts from wms.shipment_line where ordnum = '<ordnum>' and ordlin = '<ordlin>'`). `PENDING` means not yet allocated; `ALLOCATED` means allocated but not released to picking.

**3. Did anyone take the task?**
```sql
select wrkque, oprcod, wrkstat, pri, crt_dte, ack_dte, ack_usr
from wms.wrkque
where ref_typ = 'PCKWRK' and ref_id in (
    select wrkref from wms.pckwrk_dtl where ordnum = '<ordnum>' and ordlin = '<ordlin>');
```
- `PENDING` and no `ack_dte`: released but nobody picked it up. That points to labour or priority. Compare `pri` with the other pending pick tasks if it matters.
- `ACKNOWLEDGED` / `IN_PROGRESS` long after `ack_dte`: a picker started but stalled. Check the location (step 5).

**4. Is there stock to pick?**
```sql
select s.stoloc, s.untqty, s.comqty, s.pndqty, m.locsts, m.useflg, m.pckflg
from wms.invsum s join wms.locmst m on m.stoloc = s.stoloc and m.wh_id = s.wh_id
where s.prtnum = '<prtnum>'
order by s.untqty - s.comqty desc
limit 20;
```
- On hand minus committed below the remaining quantity: short on stock. Then:
  - **Holds:** check inventory of the item that is not `AVAIL` (`invdtl` with `invsts <> 'AVAIL'`, joined to `invhld` on `dtlnum` for `hldcod`, `expected_rls_dte` and `comments`).
  - **Replenishment:** check whether one is open or blocked (`wrkque` with `oprcod = 'REPLEN'`, and `pckwrk_hdr` with `wrktyp = 'REPLEN'` to the item's pick location). An RPB01-RPB04 reason code says why it's blocked.
- Stock exists only in locations with `pckflg = 0`: it needs a move or replenishment before it can be picked.

**5. Is the pick location usable?** For the `srcloc` from step 2:
```sql
select stoloc, locsts, useflg, pckflg from wms.locmst where stoloc = '<srcloc>';
select oprcod, wrkstat, crt_dte from wms.wrkque
where srcloc = '<srcloc>' and wrkstat in ('PENDING', 'ACKNOWLEDGED', 'IN_PROGRESS') limit 20;
```
`useflg = 0` means the location is blocked. An open `COUNT` task at the location means a cycle count is holding it.

**6. Impact on shipping.**
```sql
select s.ship_id, s.shpsts, s.carcod, s.late_shpdte, sl.linsts
from wms.shipment_line sl join wms.shipment s on s.ship_id = sl.ship_id
where sl.ordnum = '<ordnum>' and sl.ordlin = '<ordlin>';
```
Then that carrier's cutoff (`uc_carrier_cutoff` for `carcod`: `cutoff_time`, `stage_buffer_min`). Picking has to finish at least `stage_buffer_min` minutes before the cutoff for the shipment to make it. `dow` is the day of week; if its numbering matters, check it against a known date before relying on it.

Also check for other open exceptions on the same order; they often share a cause:

```sql
select event_id, ordlin, event_type, deadline, status
from wms.sla_exceptions
where ordnum = '<ordnum>' and status = 'PENDING';
```

The exception id in your task is the `event_id` column. The table has no
`exception_id` or `exception_type` column.

## Likely causes

| What you found | Root cause |
|---|---|
| No pick work, shipment line `PENDING` / `ALLOCATED` | not allocated, or not released to picking |
| Batch `PLANNED`, or released after the deadline | wave released late |
| Work queue `PENDING`, never acknowledged | no picker took the task (labour or priority) |
| Acknowledged / in progress, but stalled | picker blocked at the location |
| `wrkstat = SHORT`, or `rsncod` SHRT01/SHRT02 | short pick: not enough stock at the location |
| Inventory `HOLD` / `QUARANTINE`, an `invhld` row | stock on hold (QC, customer or recall) |
| Replenishment open, or an RPB01-RPB04 code | replenishment missing or blocked |
| `useflg = 0`, or a `COUNT` task at `srcloc` | location blocked or being counted |
| Picked now, after the deadline | picked late; report the cause of the delay |

## Follow-up goal

If the line still isn't fully picked, schedule one goal on this thread:
- **Condition:** line `<ordlin>` of `<ordnum>` fully picked (`sum(appqty) >= ordqty`).
- **Wake-up time:** the earlier of about an hour from now and the carrier cutoff minus `stage_buffer_min`.
- **Reason:** the root cause and the action that should clear it, for example "replenishment RPB02: source on hold; QC to release".

No goal is needed if the line is already picked, or the order has shipped or been deleted.

## Output

Use the sections from your instructions: Summary, Root cause, Evidence, Impact,
Recommended actions, Follow-up. Under Evidence, quote the statuses, quantities and
times you queried, not table dumps.
