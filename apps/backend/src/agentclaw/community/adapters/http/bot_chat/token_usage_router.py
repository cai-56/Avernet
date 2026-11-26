"""Token usage HTTP router — admin-only endpoints for bot-level Token
consumption aggregation and daily trends.

All endpoints require operator (admin) authentication.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query

from agentclaw.community.adapters.http.auth.dependencies import (
    get_current_user,
    require_operator,
)
from agentclaw.community.adapters.http.auth.models import AuthenticatedUser
from agentclaw.community.core.bot_chat.schemas import ApiResponse
from agentclaw.community.core.bot_chat.token_usage_service import TokenUsageService
from agentclaw.community.di import Injected

router = APIRouter(prefix="/api/v1/bots", tags=["bot-admin"])


def _default_from_ms(days: int = 7) -> int:
    """Return epoch ms for *days* ago (UTC)."""
    import time
    return int((time.time() - days * 86400) * 1000)


# ---------------------------------------------------------------------------
# GET /api/v1/bots/token-usage/summary
# ---------------------------------------------------------------------------

@router.get("/token-usage/summary", response_model=ApiResponse[list[dict]])
async def get_bots_token_summary(
    bot_ids: Annotated[
        str | None,
        Query(description="Comma-separated bot IDs; omit to return all bots with data"),
    ] = None,
    from_ms: Annotated[
        int | None,
        Query(description="Start time epoch ms (default: 7 days ago)"),
    ] = None,
    to_ms: Annotated[
        int | None,
        Query(description="End time epoch ms (default: now)"),
    ] = None,
    period: Annotated[
        str,
        Query(pattern="^(7d|30d|custom)$", description="Preset period: 7d / 30d / custom"),
    ] = "7d",
    user: AuthenticatedUser = Depends(require_operator),
    service: TokenUsageService = Injected(TokenUsageService),
):
    """Aggregated token usage for all (or selected) bots.

    Returns one entry per bot with ``total_input_tokens``, ``total_output_tokens``,
    ``total_tokens`` and ``total_cost``.
    """
    try:
        _from_ms = from_ms
        _to_ms = to_ms
        if period != "custom":
            days = 7 if period == "7d" else 30
            _from_ms = _default_from_ms(days)
            _to_ms = None  # up to now

        parsed_bot_ids: list[str] | None = None
        if bot_ids:
            parsed_bot_ids = [bid.strip() for bid in bot_ids.split(",") if bid.strip()]

        rows = await service.bots_token_summary(
            bot_ids=parsed_bot_ids,
            from_ms=_from_ms,
            to_ms=_to_ms,
        )
        return ApiResponse(success=True, message="ok", data=rows)
    except Exception as exc:
        return ApiResponse(success=False, message=str(exc), error_code=5999)


# ---------------------------------------------------------------------------
# GET /api/v1/bots/{bot_id}/token-usage/daily
# ---------------------------------------------------------------------------

@router.get(
    "/{bot_id}/token-usage/daily",
    response_model=ApiResponse[list[dict]],
)
async def get_bot_token_daily(
    bot_id: str,
    from_ms: Annotated[
        int | None,
        Query(description="Start time epoch ms (default: 7 days ago)"),
    ] = None,
    to_ms: Annotated[
        int | None,
        Query(description="End time epoch ms (default: now)"),
    ] = None,
    period: Annotated[
        str,
        Query(pattern="^(7d|30d|custom)$", description="Preset period: 7d / 30d / custom"),
    ] = "7d",
    user: AuthenticatedUser = Depends(require_operator),
    service: TokenUsageService = Injected(TokenUsageService),
):
    """Daily token usage trend for a single bot.

    Returns per-day rows with ``date``, ``input_tokens``, ``output_tokens``,
    ``total_tokens`` and ``cost``.
    """
    try:
        _from_ms = from_ms
        _to_ms = to_ms
        if period != "custom":
            days = 7 if period == "7d" else 30
            _from_ms = _default_from_ms(days)
            _to_ms = None

        rows = await service.bot_token_daily(
            bot_id=bot_id,
            from_ms=_from_ms,
            to_ms=_to_ms,
        )
        return ApiResponse(success=True, message="ok", data=rows)
    except Exception as exc:
        return ApiResponse(success=False, message=str(exc), error_code=5999)
