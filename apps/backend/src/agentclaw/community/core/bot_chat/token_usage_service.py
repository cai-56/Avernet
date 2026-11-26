"""Token usage aggregation service — queries ac_otel_log_trace for per-bot
token consumption summaries and daily trends.

All queries are read-only and are scoped by bot_id + time range.
The service is compatible with both MySQL (production) and SQLite (local dev).
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Sequence

from injector import inject
from sqlalchemy import func, select
from sqlalchemy.sql.expression import cast, literal

from agentclaw.community.core.bot_chat.models import AcOtelLogTrace
from agentclaw.community.plugin_api.database import DatabasePlugin

logger = logging.getLogger(__name__)


def _utc_from_ms(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def _day_bucket(col, dialect_name: str):
    """Return a SQL expression that truncates the epoch-ms column to a date
    bucket suitable for GROUP BY.

    On SQLite the native ``strftime('%Y-%m-%d', ... / 1000, 'unixepoch')``
    works.  On MySQL we use ``FROM_UNIXTIME(col/1000, '%Y-%m-%d')``.
    Both produce a string like ``2026-11-26``.
    """
    if dialect_name == 'sqlite':
        return func.strftime('%Y-%m-%d', col / 1000, 'unixepoch')
    # MySQL / others — DATE(FROM_UNIXTIME(...)) is simpler but
    # FROM_UNIXTIME with format string gives us the exact label.
    return func.date_format(
        func.from_unixtime(col / 1000), '%Y-%m-%d',
    )


class TokenUsageService:
    """Read-only aggregations over ``ac_otel_log_trace``."""

    @inject
    def __init__(self, db: DatabasePlugin) -> None:
        # DatabasePlugin gives us an AsyncSession factory via db.session()
        self._db = db

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _time_filter(col, from_ms: int | None, to_ms: int | None):
        """Return a list of SQLAlchemy filter clauses (AND-ed)."""
        clauses = []
        if from_ms is not None:
            clauses.append(col >= from_ms)
        if to_ms is not None:
            clauses.append(col <= to_ms)
        return clauses

    # ------------------------------------------------------------------
    # summary — many bots, one aggregated row each
    # ------------------------------------------------------------------

    async def bots_token_summary(
        self,
        *,
        bot_ids: Sequence[str] | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
    ) -> list[dict]:
        """Return one row per bot with aggregated token / cost totals.

        When *bot_ids* is ``None`` (or empty) all bots with records in the
        time window are returned.
        """
        stmt = select(
            AcOtelLogTrace.bot_id,
            func.coalesce(func.sum(AcOtelLogTrace.usage_input_tokens), 0).label(
                'total_input_tokens',
            ),
            func.coalesce(func.sum(AcOtelLogTrace.usage_output_tokens), 0).label(
                'total_output_tokens',
            ),
            func.coalesce(func.sum(AcOtelLogTrace.usage_total_tokens), 0).label(
                'total_tokens',
            ),
            func.coalesce(func.sum(AcOtelLogTrace.total_cost), 0).label(
                'total_cost',
            ),
        ).where(
            AcOtelLogTrace.bot_id.isnot(None),
            *self._time_filter(AcOtelLogTrace.start_time_ms, from_ms, to_ms),
        )

        if bot_ids:
            stmt = stmt.where(AcOtelLogTrace.bot_id.in_(list(bot_ids)))

        stmt = stmt.group_by(AcOtelLogTrace.bot_id)

        async with self._db.session() as session:
            result = await session.execute(stmt)
            rows = result.all()

        return [
            {
                'bot_id': row.bot_id,
                'total_input_tokens': int(row.total_input_tokens),
                'total_output_tokens': int(row.total_output_tokens),
                'total_tokens': int(row.total_tokens),
                'total_cost': float(row.total_cost),
            }
            for row in rows
        ]

    # ------------------------------------------------------------------
    # daily trend — one bot, per-day rows
    # ------------------------------------------------------------------

    async def bot_token_daily(
        self,
        bot_id: str,
        *,
        from_ms: int | None = None,
        to_ms: int | None = None,
    ) -> list[dict]:
        """Return per-day token / cost rows for a single bot."""
        async with self._db.session() as session:
            dialect_name = session.bind.dialect.name if session.bind else 'mysql'
            day = _day_bucket(AcOtelLogTrace.start_time_ms, dialect_name)

            stmt = (
                select(
                    day.label('date'),
                    func.coalesce(
                        func.sum(AcOtelLogTrace.usage_input_tokens), 0,
                    ).label('input_tokens'),
                    func.coalesce(
                        func.sum(AcOtelLogTrace.usage_output_tokens), 0,
                    ).label('output_tokens'),
                    func.coalesce(
                        func.sum(AcOtelLogTrace.usage_total_tokens), 0,
                    ).label('total_tokens'),
                    func.coalesce(func.sum(AcOtelLogTrace.total_cost), 0).label(
                        'cost',
                    ),
                )
                .where(
                    AcOtelLogTrace.bot_id == bot_id,
                    *self._time_filter(AcOtelLogTrace.start_time_ms, from_ms, to_ms),
                )
                .group_by(day)
                .order_by(day)
            )

            result = await session.execute(stmt)
            rows = result.all()

        return [
            {
                'date': row.date,
                'input_tokens': int(row.input_tokens),
                'output_tokens': int(row.output_tokens),
                'total_tokens': int(row.total_tokens),
                'cost': float(row.cost),
            }
            for row in rows
        ]
