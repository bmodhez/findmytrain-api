"""PostgreSQL service using asyncpg for cell-tower data."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import asyncpg

logger = logging.getLogger(__name__)

_pool: Optional[asyncpg.Pool] = None


async def connect() -> asyncpg.Pool:
    """Create (or return existing) asyncpg connection pool."""
    global _pool
    if _pool is None:
        dsn = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/findmytrain")
        _pool = await asyncpg.create_pool(dsn=dsn, min_size=2, max_size=10)
        logger.info("PostgreSQL pool created (%s).", dsn.split("@")[-1])
    return _pool


async def close() -> None:
    """Close the connection pool."""
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None
        logger.info("PostgreSQL pool closed.")


# ── Schema ───────────────────────────────────────────────────────────────────

async def create_tables() -> None:
    """Create cell-tower tables if they do not already exist."""
    pool = await connect()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cell_tower_reports (
                id          BIGSERIAL PRIMARY KEY,
                mcc         INT NOT NULL,
                mnc         INT NOT NULL,
                lac         INT NOT NULL,
                cell_id     INT NOT NULL,
                lat         DOUBLE PRECISION NOT NULL,
                lon         DOUBLE PRECISION NOT NULL,
                train_no    VARCHAR(10),
                ts          TIMESTAMPTZ DEFAULT NOW(),
                created_at  TIMESTAMPTZ DEFAULT NOW()
            );
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cell_tower_locations (
                id          BIGSERIAL PRIMARY KEY,
                mcc         INT NOT NULL,
                mnc         INT NOT NULL,
                lac         INT NOT NULL,
                cell_id     INT NOT NULL,
                lat         DOUBLE PRECISION NOT NULL,
                lon         DOUBLE PRECISION NOT NULL,
                sample_count INT DEFAULT 1,
                updated_at  TIMESTAMPTZ DEFAULT NOW(),
                UNIQUE (mcc, mnc, lac, cell_id)
            );
            """
        )
        # Index for fast look-ups
        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_ct_loc_lookup
            ON cell_tower_locations (mcc, mnc, lac, cell_id);
            """
        )
    logger.info("Cell-tower tables ensured.")


# ── Writes ───────────────────────────────────────────────────────────────────

async def insert_cell_report(data: Dict[str, Any]) -> int:
    """Insert a single cell-tower report and update the averaged location.

    Returns the new report row id.
    """
    raw_ts = data.get("ts")
    if isinstance(raw_ts, datetime):
        parsed_ts = raw_ts
    elif isinstance(raw_ts, str) and raw_ts.strip():
        try:
            parsed_ts = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        except ValueError:
            parsed_ts = datetime.now(timezone.utc)
    else:
        parsed_ts = datetime.now(timezone.utc)

    pool = await connect()
    async with pool.acquire() as conn:
        async with conn.transaction():
            row_id: int = await conn.fetchval(
                """
                INSERT INTO cell_tower_reports (mcc, mnc, lac, cell_id, lat, lon, train_no, ts)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                RETURNING id;
                """,
                data["mcc"],
                data["mnc"],
                data["lac"],
                data["cellId"],
                data["lat"],
                data["lon"],
                data.get("trainNo"),
                parsed_ts,
            )

            # Upsert the averaged location
            await conn.execute(
                """
                INSERT INTO cell_tower_locations (mcc, mnc, lac, cell_id, lat, lon, sample_count)
                VALUES ($1, $2, $3, $4, $5, $6, 1)
                ON CONFLICT (mcc, mnc, lac, cell_id)
                DO UPDATE SET
                    lat = (cell_tower_locations.lat * cell_tower_locations.sample_count + EXCLUDED.lat)
                          / (cell_tower_locations.sample_count + 1),
                    lon = (cell_tower_locations.lon * cell_tower_locations.sample_count + EXCLUDED.lon)
                          / (cell_tower_locations.sample_count + 1),
                    sample_count = cell_tower_locations.sample_count + 1,
                    updated_at   = NOW();
                """,
                data["mcc"],
                data["mnc"],
                data["lac"],
                data["cellId"],
                data["lat"],
                data["lon"],
            )

    return row_id


async def insert_cell_reports_bulk(reports: List[Dict[str, Any]]) -> int:
    """Insert multiple cell-tower reports. Returns the count inserted."""
    count = 0
    for report in reports:
        await insert_cell_report(report)
        count += 1
    return count


# ── Reads ────────────────────────────────────────────────────────────────────

async def get_cell_location(
    mcc: int, mnc: int, lac: int, cell_id: int
) -> Optional[Dict[str, Any]]:
    """Look up the averaged location for a cell tower.

    Returns ``None`` if the tower is unknown.
    """
    pool = await connect()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT mcc, mnc, lac, cell_id, lat, lon, sample_count
            FROM cell_tower_locations
            WHERE mcc = $1 AND mnc = $2 AND lac = $3 AND cell_id = $4;
            """,
            mcc,
            mnc,
            lac,
            cell_id,
        )
    if row is None:
        return None
    return dict(row)


async def get_recent_train_pings(
    train_no: str,
    max_age_seconds: int = 300,
) -> List[Dict[str, Any]]:
    """Return recent cell_tower_reports rows for `train_no` within `max_age_seconds`."""
    pool = await connect()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT lat, lon, ts, created_at, train_no
            FROM cell_tower_reports
            WHERE UPPER(COALESCE(train_no, '')) = $1
              AND created_at >= NOW() - ($2 * INTERVAL '1 second')
            ORDER BY created_at DESC
            LIMIT 5;
            """,
            train_no.strip().upper(),
            int(max_age_seconds),
        )
    return [dict(r) for r in rows]
