---
name: sla-completed
description: Handle a late completion on the same thread as the original SLA exception. The line that missed its picking deadline has now been fully picked, or the order that missed its shipping deadline has now shipped. Confirm it with a fresh query, then close the exception. Use for events of type picking.sla.completed and shipping.sla.completed.
---

# SLA completed

The work behind this exception has been done, after its deadline. This is the same
thread as the exception, so your investigation is in the conversation above. **Don't
investigate again.** Run the two queries below, decide, and write your report. No other
queries are needed, whatever the result.

## Steps

**1. Confirm it with fresh data.** Never reuse numbers from earlier in the thread.

Picking, `picking.sla.completed`:
```sql
select l.ordqty, coalesce(sum(d.appqty), 0) as picked
from wms.ord_line l
left join wms.pckwrk_dtl d on d.ordnum = l.ordnum and d.ordlin = l.ordlin
where l.ordnum = '<ordnum>' and l.ordlin = '<ordlin>'
group by l.ordqty;
```
Confirmed when `picked >= ordqty`.

Shipping, `shipping.sla.completed`:
```sql
select ship_date from wms.ord where ordnum = '<ordnum>';
```
Confirmed when `ship_date` is not null.

**2. Is the exception still open?** The exception id is the `event_id` column.
```sql
select status, resolved_at from wms.sla_exceptions where event_id = '<exception_id>';
```

**3. Decide.**

| Situation | What to do |
|---|---|
| Confirmed, status `PENDING` | Call `resolve_exception` with `RESOLVED`, **once**. A person approves it. When it returns, write your report; don't call it again. |
| Confirmed, already closed | Nothing to close. Report it. |
| Not confirmed: `picked < ordqty`, or `ship_date` is null | **Don't call `resolve_exception`, with any status.** The event alone is not proof; the database decides. Report that the exception stays open and what the data shows. |

Don't schedule a goal once it is confirmed: there is nothing left to wait for. If a goal
you scheduled earlier on this thread wakes up later, it only has to report that the
exception is already handled.

## Output

Use the sections from your instructions, kept short:
- **Summary:** completed, and how late compared with the deadline.
- **Root cause:** the cause of the delay you found earlier in this thread, or "unknown"
  if it was never investigated here.
- **Evidence:** the fresh query result.
- **Impact:** for a late pick, whether the order can still make its shipment.
- **Recommended actions:** only what is still needed, or none.
- **Follow-up:** none needed, or why the exception stays open.
