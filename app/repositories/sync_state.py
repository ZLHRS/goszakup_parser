from __future__ import annotations

from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.entities import SyncState


async def get_state(session: AsyncSession, stage: str) -> dict[str, Any] | None:
    row = await session.scalar(select(SyncState).where(SyncState.stage == stage))
    return row.cursor if row else None


async def set_state(session: AsyncSession, stage: str, cursor: dict[str, Any]) -> None:
    row = await session.scalar(select(SyncState).where(SyncState.stage == stage))
    if row is None:
        session.add(SyncState(stage=stage, cursor=cursor))
    else:
        row.cursor = cursor
