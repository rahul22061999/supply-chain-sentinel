"""
Dashboard API metrics

GET /api/v1/metrics/overview    Active orders, at-risk orders, breached orders, shipped orders in the last 24 hours
GET /api/v1/metrics/throughput  Hourly orders received and shipped
GET /api/v1/metrics/exceptions  Exception counts grouped by cause

order management

GET /api/v1/orders                         Paginated and filtered order state
GET /api/v1/orders/{order_id}              Complete current state of an order
GET /api/v1/orders/{order_id}/lines        Individual order lines and picking progress
GET /api/v1/orders/{order_id}/events       Historical event timeline
GET /api/v1/orders/{order_id}/exceptions   All exceptions associated with the order


exceptions

GET /api/v1/exceptions                   Filterable exception queue
GET /api/v1/exceptions/{exception_id}    Individual exception details
PATCH /api/v1/exceptions/{exception_id}  Update acknowledgement, assignment or resolution

event logs

GET /api/v1/events               Paginated Flink output events
GET /api/v1/events/{event_id}    Individual event and JSON payload

pipeline monitoring

GET /api/v1/pipeline/health       CDC, Flink and database connectivity
GET /api/v1/pipeline/metrics      Processing latency, throughput, checkpoint status, failed writes and consumer lag where applicable


real time updates

GET /api/v1/stream/events   Server-Sent Events for dashboard updates


application liveness

GET /health/live         Application liveness
GET /health/ready        Application readiness
"""

