
PICKING_SLA = "picking.sla.exception"
SHIPPING_SLA = "shipping.sla.exception"
PICKING_COMPLETED = "picking.sla.completed"     # picked, after missing its deadline
SHIPPING_COMPLETED = "shipping.sla.completed"   # shipped, after missing its deadline
GOAL_WAKEUP = "agent.schedule.goal"
HUMAN_DECISION = "agent.human.decision"
APPROVAL_REQUIRED = "agent.approval.required"

AGENT_INPUTS = (PICKING_SLA, SHIPPING_SLA, PICKING_COMPLETED, SHIPPING_COMPLETED, GOAL_WAKEUP, HUMAN_DECISION)