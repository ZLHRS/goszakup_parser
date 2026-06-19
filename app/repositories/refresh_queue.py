from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


async def enqueue_buy_ids(
    session: AsyncSession,
    buy_ids: list[int],
    *,
    reason: str,
    priority: int = 100,
) -> None:
    if not buy_ids:
        return

    rows = [{"buy_id": int(buy_id), "reason": reason, "priority": priority} for buy_id in set(buy_ids)]

    await session.execute(
        text(
            """
            insert into buy_refresh_queue (buy_id, reason, priority, status, attempts, next_retry_at, updated_at)
            select
                x.buy_id,
                x.reason,
                x.priority,
                'pending',
                0,
                now(),
                now()
            from jsonb_to_recordset(cast(:rows as jsonb))
                as x(buy_id bigint, reason text, priority int)
            on conflict (buy_id)
            do update set
                reason = excluded.reason,
                priority = least(buy_refresh_queue.priority, excluded.priority),
                status = 'pending',
                next_retry_at = now(),
                updated_at = now()
            """
        ),
        {"rows": __import__("json").dumps(rows, ensure_ascii=False)},
    )


async def claim_batch(session: AsyncSession, *, limit: int) -> list[int]:
    result = await session.execute(
        text(
            """
            with picked as (
                select q.buy_id
                from buy_refresh_queue q
                where q.status = 'pending'
                  and q.next_retry_at <= now()
                order by q.priority asc, q.updated_at asc
                limit :limit
                for update skip locked
            )
            update buy_refresh_queue q
            set status = 'running',
                updated_at = now()
            from picked
            where q.buy_id = picked.buy_id
            returning q.buy_id
            """
        ),
        {"limit": limit},
    )
    return [int(row[0]) for row in result.fetchall()]


async def mark_done(session: AsyncSession, buy_id: int) -> None:
    await mark_done_batch(session, [buy_id])


async def mark_done_batch(session: AsyncSession, buy_ids: list[int]) -> None:
    if not buy_ids:
        return
    await session.execute(
        text("delete from buy_refresh_queue where buy_id = any(:buy_ids)"),
        {"buy_ids": buy_ids},
    )


async def mark_retry(session: AsyncSession, buy_id: int, error: str) -> None:
    await mark_retry_batch(session, [buy_id], error)


async def mark_retry_batch(session: AsyncSession, buy_ids: list[int], error: str) -> None:
    if not buy_ids:
        return
    await session.execute(
        text(
            """
            update buy_refresh_queue
            set status = 'pending',
                attempts = attempts + 1,
                last_error = :error,
                next_retry_at = now() + make_interval(secs => least((attempts + 1) * 15, 300)),
                updated_at = now()
            where buy_id = any(:buy_ids)
            """
        ),
        {
            "buy_ids": buy_ids,
            "error": error[:4000],
        },
    )