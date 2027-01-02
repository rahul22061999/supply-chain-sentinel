from __future__ import annotations

from sqlalchemy.exc import NoResultFound, DatabaseError
from sqlalchemy import text

import time

from logging import getLogger

logger = getLogger(__name__)


async def get_active_order_count(db) -> int | None:
    try:
        start = time.perf_counter()
        result = await db.execute(
            text("""
            SELECT COUNT(DISTINCT d.ordnum)                                                                                                                                                                                                          
              FROM wms.pckwrk_hdr h                                                                                                                                                                                                                    
              JOIN wms.pckwrk_dtl d ON d.wrkref = h.wrkref AND d.wh_id = h.wh_id                                                                                                                                                                       
              JOIN wms.ord o ON o.ordnum = d.ordnum                                                                                                                                                                                                    
              WHERE h.wrktyp = 'PICK'                                                                                                                                                                                                                  
                AND d.appqty < d.pckqty                                                                                                                                                                                                                
                AND o.ship_date IS NULL;
            """
                 )
        )
        end = time.perf_counter()
        logger.info(f"get_active_order_count: {end - start}")
        return result.scalar_one()
    except DatabaseError as e:
        logger.exception("Failed to fetch active order count")


async def get_at_risk_order_count(db, hours: int) -> int | None:
    try:
        result = await db.execute(
            text("""
                SELECT COUNT(*)
                FROM wms.order_state s
                JOIN wms.ord o ON o.ordnum = s.ordnum
                CROSS JOIN LATERAL (
                    SELECT now() AT TIME ZONE 'America/Los_Angeles' AS now_local
                ) t
                WHERE o.ship_date IS NULL
                  AND NOT EXISTS (
                      SELECT 1
                      FROM wms.sla_exceptions e
                      WHERE e.ordnum = s.ordnum
                        AND e.status = 'PENDING'
                  )
                  AND (
                      CAST(s.state->'ord'->>'shipping_deadline' AS timestamp)
                          BETWEEN t.now_local
                          AND t.now_local + make_interval(hours => :hours)
                      OR EXISTS (
                          SELECT 1
                          FROM jsonb_each(s.state->'ord_line') AS l(ordlin, line)
                          WHERE NOT CAST(l.line->>'is_picked' AS boolean)
                            AND CAST(l.line->>'picking_deadline' AS timestamp)
                                BETWEEN t.now_local
                                AND t.now_local + make_interval(hours => :hours)
                      )
                  )
            """),
            {"hours": hours}
        )

        return result.scalar_one()

    except DatabaseError as e:
        logger.exception("Failed to fetch order risk count")


async def get_order_breached_sla_count(db) -> int | None:
    try:
        result = await db.execute(
            text("""
                SELECT COUNT(DISTINCT e.ordnum)                                                                                                                                                                                                          
              FROM wms.sla_exceptions e                                                                                                                                                                                                                
              JOIN wms.ord o ON o.ordnum = e.ordnum                                                                                                                                                                                                    
              WHERE e.status = 'PENDING'                                                                                                                                                                                                               
                AND o.ship_date IS NULL
            """)

        )
        return result.scalar_one()

    except DatabaseError as e:
        logger.exception("Failed to fetch order breached count")


async def get_order_shipped_count(db, hours: int) -> int | None:
    try:
        result = await db.execute(text("""
        SELECT COUNT(*)                                                                                                                                                                                                                          
          FROM wms.ord                                                                                                                                                                                                                             
          WHERE ship_date >= (now() AT TIME ZONE 'America/Los_Angeles') - make_interval(hours => :hours)
        """),
            {"hours": hours}
        )

        return result.scalar_one()

    except DatabaseError as e:
        logger.exception("Failed to fetch order shipped count")


async def get_order_throughput_by_hours(db, hours: int) -> list[dict]:
    try:
        result = await db.execute(
            text("""
                    SELECT
                        h AS hour,
                        (
                            SELECT COUNT(*)
                            FROM wms.ord
                            WHERE entdte >= to_char(h, 'YYYY-MM-DD HH24:MI:SS')
                              AND entdte < to_char(
                                  h + interval '1 hour',
                                  'YYYY-MM-DD HH24:MI:SS'
                              )
                        ) AS received,
                        (
                            SELECT COUNT(*)
                            FROM wms.ord
                            WHERE ship_date >= h
                              AND ship_date < h + interval '1 hour'
                        ) AS shipped
                    FROM generate_series(
                        date_trunc('hour', now() AT TIME ZONE 'America/Los_Angeles')
                            - make_interval(hours => :hours - 1),
                        date_trunc('hour', now() AT TIME ZONE 'America/Los_Angeles'),
                        interval '1 hour'
                    ) AS h
                    ORDER BY h
                """),
            {"hours": hours}
        )

        return [dict(row) for row in result.mappings()]

    except DatabaseError as e:
        logger.exception("Failed to fetch order throughput count")