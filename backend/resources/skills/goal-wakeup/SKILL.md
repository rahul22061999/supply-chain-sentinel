---
name: goal-wakeup
description: Handle a scheduled follow-up (agent.schedule.goal). The agent is waking up on the same thread as the original SLA exception to check, with fresh queries, whether the goal it set earlier has been achieved, then closes the goal, schedules another check, or escalates. Use for events of type agent.schedule.goal.
---

# Goal wake-up

You are waking up for a follow-up goal **you scheduled earlier in this thread**,
while investigating a picking or shipping SLA exception. The event tells you the
goal (`goal_id`), why it was set (`reason`), the exception (`exception_id`), this
attempt (`retry_count` of `max_retries`), and notes from earlier checks
(`comments`).

This is the same thread, so the original exception, your investigation and the
goal's exact condition are already in the conversation above. **Build on them; don't
start the investigation over.**

## Method: ReAct

Repeat until you can say achieved or not achieved, or about 5 queries:

1. **Thought**: what you need to confirm next.
2. **Action**: one read-only `SELECT` with the SQL tool.
3. **Observation**: what the rows show, in one or two lines.

## Steps

**1. Recall the goal.** Find in this thread the goal with this `goal_id`: its
condition, the order or line it is about, and the root cause and actions from your
last turn. If the thread doesn't contain it, rebuild it from the exception: look up
`exception_id` in `wms.sla_exceptions` (`ordnum`, `ordlin`, `event_type`,
`deadline`, `payload`).

**2. Has someone already handled it?**
```sql
select status, resolved_at from wms.sla_exceptions where event_id = '<exception_id>';
```
If it is no longer `PENDING`, the exception was resolved outside this thread; check
the condition anyway, then close the goal.

**3. Check the condition now, with fresh data.** Never reuse numbers from earlier in
the thread for this; the point is what is true now.

Picking goal, "line `<ordlin>` of `<ordnum>` fully picked":
```sql
select l.ordqty, coalesce(sum(d.appqty), 0) as picked
from wms.ord_line l
left join wms.pckwrk_dtl d on d.ordnum = l.ordnum and d.ordlin = l.ordlin
where l.ordnum = '<ordnum>' and l.ordlin = '<ordlin>'
group by l.ordqty;
```

Shipping goal, "order `<ordnum>` shipped":
```sql
select ship_date from wms.ord where ordnum = '<ordnum>';
```

Either goal: if the order is gone (no row in `wms.ord`), it was cancelled or deleted
and the goal no longer applies.

**4. If not achieved, what changed since the last check?** Compare with the
numbers in the thread and in `comments`: did the picked quantity go up, did a status
move (pick task, work queue, shipment line, trailer)? Re-check only the blocker you
named last time, using the queries from the picking-sla-exception or
shipping-sla-exception skill. If it has cleared but the goal still isn't met, find the
new blocker briefly.

**5. Decide.**

| Situation | Goal status | What to do |
|---|---|---|
| Condition met | `COMPLETED` | Report it, with evidence. Resolve the exception if the exception status tool is available. If the order has shipped, the thread can be closed. |
| Not met, progress since the last check | stays `PENDING` | If `retry_count < max_retries`: schedule the next check with `retry_count + 1`, sooner if the next deadline or cutoff is close. |
| Not met, no progress or a new blocker | stays `PENDING` | Update the root cause and recommended actions. Reschedule as above, and flag that the action hasn't happened. |
| Not met, and `retry_count` has reached `max_retries` | `FAILED` | Don't reschedule. Escalate: say clearly that it needs a person, with the blocker and everything tried. |
| Order shipped, cancelled or deleted, so the goal no longer applies | `CANCELLED` | Report why, and schedule nothing. |

Update this same goal (same `goal_id`) rather than creating a new one, so the thread
keeps one goal per exception. Add one line to `comments` with what you saw this time,
such as "13:05: picked 7/10, replen still RPB02".

## Output

Use the sections from your instructions, focused on the goal:
- **Summary:** goal achieved or not, in one sentence.
- **Root cause:** unchanged, cleared, or a new one.
- **Evidence:** the fresh query results, and what changed since the last check.
- **Impact:** whether the next deadline or carrier cutoff is still reachable.
- **Recommended actions:** only what is still needed.
- **Follow-up:** the goal's new status, and the next wake-up time or the escalation.
