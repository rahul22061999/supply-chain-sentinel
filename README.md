Project scope - impact tracer

Objective:
Build intelligent system, that detect supplier shortages, traces their cascading impact on order, 
quantifies idnancial exposure and recommends inventory balancing and mitigation action across warehouses 

In-Scope

Distribution Centers: 3 (East, Mid, West)
Suppliers: 6 suppliers providing 15 critical components
Supplier Risk: Each supplier has a dynamic risk score based on historical reliability and current supply performance
Demand: Customer and production orders received across the three zones (East, Mid, West)
Core Capabilities:
Detect supplier shipment shortages / misses
Trace multi-tier impact on components and downstream orders
Calculate financial impact (revenue at risk)
Determine whether inventory balancing (transfers) between distribution centers is required
Recommend prioritized mitigation actions

Key Decision the System Supports
When a supplier shortage occurs, should inventory be rebalanced across East, Mid, and West distribution centers, and which orders should be prioritized?

---

# Synthetic ERP + multi-warehouse WMS data layer

Four independent SQLite databases that behave like a real enterprise estate: one ERP and three WMS instances (East / Midwest / West)
with linked, internally consistent operational history. This is the source data for Impact Tracer; no UI, API or ingestion pipeline lives here.

| Database | Tables | Identity |
|---|---|---|
| `data/erp.db` | 36 | descriptive names (`sales_order_header`, `inventory_position`, ...), ids like `SO-10045`, `PO-20017`, `TRF-10003` |
| `data/wms_east.db` | 162 | `WH_EAST_001`, abbreviated names (`ordhdr`, `invsum`, ...), ids like `E-ORD-0000123` |
| `data/wms_mid.db` | 162 | `WH_MID_001`, identical schema, different data, ids `M-...` |
| `data/wms_west.db` | 162 | `WH_WEST_001`, identical schema, different data, ids `W-...` |

## Run it

```bash
python scripts/build_all.py            # idempotent: skips phases already done
python scripts/build_all.py --reset    # deletes only the 4 generated .db files (+ .sim_state.pkl) and rebuilds (~30 s)
python scripts/validate_data.py        # 21 checks, non-zero exit on failure
python scripts/scenarios.py            # shows where each of the 12 business scenarios lives in the data
IMPACT_DB_DIR=/some/dir python scripts/build_all.py   # build somewhere else (e.g. backend/db)
```

Individual phases: `create_schema.py` -> `seed_master_data.py` -> `seed_wms.py` -> `seed_erp.py` -> `seed_transactions.py` -> `simulate_changes.py` -> `generate_metadata.py` -> `validate_data.py`.
Phase completion is recorded in each database's `PRAGMA user_version` bit flags, so re-running never duplicates data. Standard library only. The build is
fully deterministic (identical results for any `PYTHONHASHSEED`).

Time window (UTC): opening balance 2026-10-04T22:00Z; 33 days of history to 2026-11-07T00:00Z; incremental changes 2026-11-07 -> 2026-11-08T06:00Z.

## Inventory quantity model (WMS `invsum`, mirrored in ERP `inventory_position`)

```
onhand      physical units in the building, any status. Deducted ONLY at shipment / transfer-ship (or physical adjustment / scrap).
staged, qhold, damaged, quar   subsets of on-hand that are NOT allocatable (by invdtl.inv_sts)
reserved    open reservations (invres ACTIVE): rsv_ord (customer orders) + rsv_trf (transfers). Created at commitment.
allocated   reserved units bound to specific invdtl rows (wave time). A SUBSET of reserved - never subtract both.
picked      allocated units moved to outbound staging (inv_sts=PICKED); still on-hand and reserved until shipped.
available   = onhand - staged - qhold - damaged - quar - rsv_ord - rsv_trf          (materialised in invavail)
in-transit  intransit_in_qty: shipped by another warehouse, not yet received. NOT on-hand anywhere.
backordered orduncommit/ordbacklog demand. Never physical.
```
ERP: `reserved_qty` = rsv_ord, `committed_qty` = rsv_trf, `hold_qty` = staged+qhold+damaged+quar, `in_transit_qty` = intransit_in, so
`available_qty = on_hand - hold - reserved - committed` equals the WMS value at the same `source_change_sequence` (= `invsum.version_seq`).

Order line: `req_qty = ship_qty + commit_qty(open) + uncommit_qty(open) + cancel_qty`, and `ship <= pack <= pick <= alloc`.
Order status (WMS `ordsts`): NEW, HOLD, BACKORDER, PARTIAL_COMMIT, COMMITTED, RELEASED, PICKING, PICKED, PACKED, PART_SHIPPED, SHIPPED, CANCELLED, REJECTED.

## ERP <-> WMS integration

- Orders, POs, transfer requests flow ERP -> WMS (`ORDER_RELEASE`, `PO_RELEASE`, `TRANSFER_REQUEST`...); acks, inventory sync, receipts, shipments flow WMS -> ERP.
- `ifmsg` / `integration_message` carry `idempotency_key` (unique). Duplicate deliveries, transient failures and retries are generated and recorded in `iferr` / `integration_error`; nothing is created twice.
- ERP inventory is updated only through `INVENTORY_SYNC` messages and an older `source_change_sequence` never overwrites a newer one. Lag is deliberate and traceable:
  messages tagged `SYNC_LAG_SCENARIO`, and any ERP/WMS difference must be explained by an unprocessed `erp_inv_out` row (validation check 16).
- ERP picks fulfilment warehouses from an availability **snapshot** taken every 12 h, so releases can be based on stale stock (`sales_order_exception.STALE_AVAILABILITY`).
- No cross-database foreign keys. Cross-system links are business references (`ordhdr.erp_ord_ref`, `pohdr.erp_po_ref`, `trfhdr.erp_trf_ref`, ...); see `metadata/erp_wms_mappings.json`.

## CDC

Triggers on 32 WMS and 14 ERP business tables write `change_log` (`change_id` AUTOINCREMENT, `source_table`, `record_pk`, `operation_type`, `changed_at`,
`transaction_reference`, `before_json`, `after_json`) in the same transaction as the change. Boundaries are recorded in `sysparam`
(`cdc.initial_history_max_change_id`, `cdc.incremental_window`) and `etl_run`; `etl_checkpoint` starts at 0 / NOT_STARTED. Incremental pull per source:

```sql
SELECT * FROM change_log WHERE change_id > :last_checkpoint ORDER BY change_id LIMIT 5000;   -- then store MAX(change_id) only after the batch is committed downstream
```
Note: `DELETE` rows are stamped with the latest change timestamp already in that database (no wall clock), keeping generated history deterministic.

## Regional behaviour baked into the data

East: deep stock on selected SKUs (SKU-1001/1002 especially), normal operations, source of most transfers. Midwest: balanced, some tight SKUs, steady transfers.
West: ~30 high-demand SKUs with thin stock, most supplier delays (delay days, second delays, longer for hot SKUs), most backlog, depends on East/Mid transfers.
A demand surge (2026-10-24 .. 10-27) hits all regions with extra EXPRESS orders. The 12 required scenarios are located by `scripts/scenarios.py`.

## Metadata

`metadata/data_dictionary.jsonl` (one row per column per database, incl. PK/FK, process, CDC flag, observed status values), `metadata/table_relationships.json`
(FKs, cross-system links, business-process chains), `metadata/erp_wms_mappings.json` (table/column/status/identifier/message mappings). Regenerate with `generate_metadata.py`.

## Notes

- Generated databases are ~420 MB (mostly `change_log` before/after images) and git-ignored. `data/.sim_state.pkl` holds the simulator's event queue so `simulate_changes.py` resumes exactly where history ended.
- The empty databases already present in `backend/db/` were not touched; point `IMPACT_DB_DIR` at that folder if you prefer to build there.
- Everything is synthetic. Quantities, delays and failure rates are tuned for realistic variety, not calibrated to any real company.
