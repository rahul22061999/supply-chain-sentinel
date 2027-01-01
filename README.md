# Goal-Oriented Proactive Agent

## 1. Objective

Maintain a 72-hour order-to-delivery SLA for at least 95% of orders
across the supply chain network.

Continuously monitor operational events to detect fulfillment
bottlenecks, data inconsistencies, and potential SLA violations
within four hours of occurrence, proactively initiate investigations,
identify root causes, and recommend or execute corrective actions.

## 2. Functional Requirements


- Orders and fulfillment data.
- Inventory and warehouse transactions.
- Detected operational exceptions.
- Investigation records and workflow state.
- Corrective actions and approval history.


## 2.1 Non-Functional Requirements

- **Change Data Capture (CDC):** Utilize Debezium to capture database changes from the Write-Ahead Log (WAL) and publish change events to downstream consumers and processing workers.
- **Event Processing and Deduplication:** Leverage Apache Spark Structured Streaming to process, normalize, correlate, and deduplicate incoming change events before triggering agent workflows.
- **SLA-Driven Agent Execution:** Implement an agent harness that orchestrates investigations, prioritizes operational exceptions, and manages execution based on predefined workflow SLAs.
- **Real-Time Outcome Reporting:** Each agent must publish investigation findings, execution status, recommended actions, and outcomes to the UI for operational visibility.
- **Durable Workflow Execution:** Each agent workflow must be associated with a unique thread ID and maintain persistent execution state, enabling event-driven activation, suspension, resumption, and recovery without losing historical context.


## Core logic

- Event ingestion and SLA monitoring  Flink
- Listen exclusively to ord table changes through CDC.
- Every order contains an insertion timestamp that marks the beginning of its fulfillment lifecycle.
- Maintain keyed state in Flink for each active order using ord_id.
- Define configurable SLA windows for each fulfillment milestone.
- Register processing-time timers for the expected completion deadlines.
- When a milestone is completed, update the order state and cancel its corresponding timer.
- When a timer expires and the milestone remains incomplete, emit an SLA violation event.
- Clear order state and outstanding timers upon successful fulfillment or cancellation.