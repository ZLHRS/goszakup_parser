from __future__ import annotations

import logging
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import Settings
from app.core.graphql import GraphQLClient
from app.core.queries import (
    RECENT_LOTS_DELTA_QUERY,
    RECENT_PLANS_DELTA_QUERY,
    TRD_BUY_PAGE_QUERY,
)
from app.core.utils import parse_dt, unique_ints
from app.repositories.refresh_queue import enqueue_buy_ids
from app.repositories.sync_state import get_state, set_state
from app.repositories.upserts import upsert_plans

logger = logging.getLogger("app.discovery")


class DiscoveryService:
    def __init__(
        self,
        settings: Settings,
        gql: GraphQLClient,
        session_factory: async_sessionmaker,
    ) -> None:
        self.settings = settings
        self.gql = gql
        self.session_factory = session_factory

    async def process_next_bootstrap_slice(self) -> dict[str, Any] | None:
        async with self.session_factory() as session:
            # поддержка старого состояния bootstrap_publish_month
            state = await get_state(session, "bootstrap_publish_cursor")
            if not state:
                state = await get_state(session, "bootstrap_publish_month")
            await session.commit()

        date_from = parse_dt(state["cursor"]) if state and state.get("cursor") else None
        if date_from is None:
            date_from = parse_dt(state["month"]) if state and state.get("month") else None

        # Приоритизируем дату из настроек, если она позже, чем в БД
        # Это позволяет пропустить старые данные, просто изменив BOOTSTRAP_FROM в .env
        if date_from is None or date_from < self.settings.bootstrap_from:
            date_from = self.settings.bootstrap_from

        now = datetime.now(tz=UTC)

        if date_from >= now:
            logger.info("Bootstrap skipped | reason=no_more_slices")
            return None

        raw_date_to = date_from + timedelta(days=self.settings.bootstrap_slice_days)
        date_to = min(raw_date_to, now)

        logger.info(
            "Bootstrap next slice selected | from=%s | to=%s | slice_days=%s",
            date_from.isoformat(),
            date_to.isoformat(),
            self.settings.bootstrap_slice_days,
        )

        enqueued = await self._bootstrap_slice(date_from, date_to)

        return {
            "from": date_from.isoformat(),
            "to": date_to.isoformat(),
            "enqueued": enqueued,
        }

    async def _bootstrap_slice(self, date_from: datetime, date_to: datetime) -> int:
        started = time.perf_counter()
        gql_filter = {"publishDate": [date_from.isoformat(), date_to.isoformat()]}
        enqueued_total = 0
        page_no = 0

        logger.info(
            "Bootstrap slice start | from=%s | to=%s | slice_days=%s",
            date_from.isoformat(),
            date_to.isoformat(),
            self.settings.bootstrap_slice_days,
        )

        async for rows in self.gql.paginate(
            query=TRD_BUY_PAGE_QUERY,
            list_key="TrdBuy",
            variables={"filter": gql_filter},
        ):
            page_no += 1
            buy_ids = unique_ints(row.get("id") for row in rows)

            async with self.session_factory() as session:
                await enqueue_buy_ids(
                    session,
                    buy_ids,
                    reason=f"bootstrap:{date_from.date().isoformat()}..{date_to.date().isoformat()}",
                    priority=50,
                )
                await session.commit()

            enqueued_total += len(buy_ids)

            logger.info(
                "Bootstrap slice page handled | from=%s | to=%s | page=%s | page_rows=%s | enqueued_total=%s",
                date_from.date().isoformat(),
                date_to.date().isoformat(),
                page_no,
                len(buy_ids),
                enqueued_total,
            )

        async with self.session_factory() as session:
            await set_state(session, "bootstrap_publish_cursor", {"cursor": date_to.isoformat()})
            # для совместимости со старым состоянием тоже обновим
            await set_state(session, "bootstrap_publish_month", {"month": date_to.isoformat()})
            await session.commit()

        logger.info(
            "Bootstrap slice done | from=%s | to=%s | enqueued=%s | pages=%s | elapsed_ms=%s",
            date_from.isoformat(),
            date_to.isoformat(),
            enqueued_total,
            page_no,
            int((time.perf_counter() - started) * 1000),
        )

        return enqueued_total

    async def enqueue_recent_buy_updates(self) -> None:
        async with self.session_factory() as session:
            state = await get_state(session, "incremental_buy_updates")
            await session.commit()

        now = datetime.now(tz=UTC)
        date_from = parse_dt(state["from"]) if state and state.get("from") else now - timedelta(days=self.settings.buy_update_overlap_days)
        gql_filter = {"lastUpdateDate": [date_from.isoformat(), now.isoformat()]}

        logger.info(
            "Incremental TrdBuy updates start | from=%s | to=%s",
            date_from.isoformat(),
            now.isoformat(),
        )

        enqueued_total = 0
        page_no = 0

        async for rows in self.gql.paginate(
            query=TRD_BUY_PAGE_QUERY,
            list_key="TrdBuy",
            variables={"filter": gql_filter},
        ):
            page_no += 1
            buy_ids = unique_ints(row.get("id") for row in rows)

            async with self.session_factory() as session:
                await enqueue_buy_ids(session, buy_ids, reason="trd_buy:last_update", priority=10)
                await session.commit()

            enqueued_total += len(buy_ids)

            logger.info(
                "Incremental TrdBuy page handled | page=%s | page_rows=%s | enqueued_total=%s",
                page_no,
                len(buy_ids),
                enqueued_total,
            )

        async with self.session_factory() as session:
            await set_state(session, "incremental_buy_updates", {"from": now.isoformat()})
            await session.commit()

        logger.info("Incremental TrdBuy updates done | enqueued=%s", enqueued_total)

    async def enqueue_recent_lot_updates(self) -> None:
        async with self.session_factory() as session:
            state = await get_state(session, "incremental_lot_updates")
            await session.commit()

        now = datetime.now(tz=UTC)
        date_from = parse_dt(state["from"]) if state and state.get("from") else now - timedelta(days=self.settings.lots_update_overlap_days)
        gql_filter = {"lastUpdateDate": [date_from.isoformat(), now.isoformat()]}

        logger.info(
            "Incremental Lots updates start | from=%s | to=%s",
            date_from.isoformat(),
            now.isoformat(),
        )

        enqueued_total = 0
        page_no = 0

        async for rows in self.gql.paginate(
            query=RECENT_LOTS_DELTA_QUERY,
            list_key="Lots",
            variables={"filter": gql_filter},
        ):
            page_no += 1
            buy_ids = unique_ints(row.get("trdBuyId") for row in rows)

            async with self.session_factory() as session:
                await enqueue_buy_ids(session, buy_ids, reason="lots:last_update", priority=20)
                await session.commit()

            enqueued_total += len(buy_ids)

            logger.info(
                "Incremental Lots page handled | page=%s | rows=%s | unique_buy_ids=%s | enqueued_total=%s",
                page_no,
                len(rows),
                len(buy_ids),
                enqueued_total,
            )

        async with self.session_factory() as session:
            await set_state(session, "incremental_lot_updates", {"from": now.isoformat()})
            await session.commit()

        logger.info("Incremental Lots updates done | enqueued=%s", enqueued_total)

    async def refresh_recent_plans(self) -> None:
        async with self.session_factory() as session:
            state = await get_state(session, "incremental_plan_updates")
            await session.commit()

        now = datetime.now(tz=UTC)
        date_from = parse_dt(state["from"]) if state and state.get("from") else now - timedelta(days=self.settings.plans_update_overlap_days)
        gql_filter = {"timestamp": [date_from.isoformat(), now.isoformat()]}

        logger.info(
            "Incremental Plans updates start | from=%s | to=%s",
            date_from.isoformat(),
            now.isoformat(),
        )

        total_rows = 0
        page_no = 0

        async for rows in self.gql.paginate(
            query=RECENT_PLANS_DELTA_QUERY,
            list_key="Plans",
            variables={"filter": gql_filter},
        ):
            page_no += 1

            async with self.session_factory() as session:
                await upsert_plans(session, rows)
                await session.commit()

            total_rows += len(rows)

            logger.info(
                "Incremental Plans page handled | page=%s | page_rows=%s | total_rows=%s",
                page_no,
                len(rows),
                total_rows,
            )

        async with self.session_factory() as session:
            await set_state(session, "incremental_plan_updates", {"from": now.isoformat()})
            await session.commit()

        logger.info("Incremental Plans updates done | upserted=%s", total_rows)