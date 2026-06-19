from __future__ import annotations

import asyncio
import logging
import time
from typing import Any
from uuid import uuid4

from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import Settings
from app.core.concurrency import AdaptiveSemaphore
from app.core.graphql import GraphQLClient
from app.core.queries import (
    LOTS_BY_BUY_IDS_QUERY,
    PLANS_BY_IDS_QUERY,
    TRD_APPS_BY_BUY_ID_QUERY,
    TRD_BUY_DETAILS_QUERY,
)
from app.core.utils import unique_ints
from app.repositories.refresh_queue import mark_done_batch, mark_retry_batch
from app.repositories.upserts import (
    replace_app_lot_plan_links,
    replace_apps_batch,
    replace_buy_files_batch_from_buys,
    replace_lot_files_batch_from_lots,
    replace_lot_plan_links,
    replace_lots_batch,
    upsert_plans,
    upsert_subjects,
    upsert_trd_buys,
)

logger = logging.getLogger("goszakup.hydrator")

PAGE_LIMIT = 200


def _chunked(items: list[int], size: int) -> list[list[int]]:
    if size <= 0:
        raise ValueError("size must be > 0")
    return [items[i:i + size] for i in range(0, len(items), size)]


class HydratorService:
    def __init__(
        self,
        settings: Settings,
        gql: GraphQLClient,
        session_factory: async_sessionmaker,
    ) -> None:
        self.settings = settings
        self.gql = gql
        self.session_factory = session_factory
        
        # Глобальный семафор на все запросы к GraphQL (динамический)
        self.gql_sem = AdaptiveSemaphore(
            min_limit=settings.gql_min_concurrency,
            max_limit=settings.gql_max_concurrency,
            initial_limit=settings.gql_initial_concurrency,
            backoff_factor=settings.gql_backoff_factor,
            name="gql_general"
        )
        
        # Отдельный (более строгий) семафор для тяжелых операций (динамический)
        self.heavy_sem = AdaptiveSemaphore(
            min_limit=1,
            max_limit=settings.gql_heavy_initial_concurrency * 2,
            initial_limit=settings.gql_heavy_initial_concurrency,
            backoff_factor=settings.gql_backoff_factor,
            name="gql_heavy"
        )

    async def fetch_buy_details(self, buy_ids: list[int]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for chunk in _chunked(buy_ids, PAGE_LIMIT):
            async with self.gql_sem:
                try:
                    async for rows in self.gql.paginate(
                        query=TRD_BUY_DETAILS_QUERY,
                        list_key="TrdBuy",
                        variables={"ids": chunk},
                    ):
                        result.extend(rows)
                    self.gql_sem.report_success()
                except Exception:
                    self.gql_sem.report_error()
                    raise
        return result

    async def fetch_lots(self, buy_ids: list[int]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for chunk in _chunked(buy_ids, PAGE_LIMIT):
            async with self.gql_sem:
                try:
                    async for rows in self.gql.paginate(
                        query=LOTS_BY_BUY_IDS_QUERY,
                        list_key="Lots",
                        variables={"buyIds": chunk},
                    ):
                        result.extend(rows)
                    self.gql_sem.report_success()
                except Exception:
                    self.gql_sem.report_error()
                    raise
        return result

    async def fetch_apps(self, buy_ids: list[int]) -> list[dict[str, Any]]:
        async def fetch_single(buy_id: int) -> list[dict[str, Any]]:
            async with self.gql_sem, self.heavy_sem:
                try:
                    single_result: list[dict[str, Any]] = []
                    async for rows in self.gql.paginate(
                        query=TRD_APPS_BY_BUY_ID_QUERY,
                        list_key="TrdApp",
                        variables={"buyId": buy_id},
                    ):
                        single_result.extend(rows)
                    self.gql_sem.report_success()
                    self.heavy_sem.report_success()
                    return single_result
                except Exception:
                    self.gql_sem.report_error()
                    self.heavy_sem.report_error()
                    raise

        results = await asyncio.gather(*(fetch_single(bid) for bid in buy_ids))
        final_result: list[dict[str, Any]] = []
        for rows in results:
            final_result.extend(rows)
        return final_result

    async def fetch_plans(self, plan_ids: list[int]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for chunk in _chunked(plan_ids, PAGE_LIMIT):
            async with self.gql_sem:
                try:
                    async for rows in self.gql.paginate(
                        query=PLANS_BY_IDS_QUERY,
                        list_key="Plans",
                        variables={"ids": chunk},
                    ):
                        result.extend(rows)
                    self.gql_sem.report_success()
                except Exception:
                    self.gql_sem.report_error()
                    raise
        return result

    async def refresh_buy_bundles(self, buy_ids: list[int]) -> bool:
        refresh_token = uuid4()
        started = time.perf_counter()

        try:
            logger.info(
                "refresh_buy_bundles start | buy_ids_count=%s | refresh_token=%s",
                len(buy_ids),
                refresh_token,
            )

            buy_rows = await self.fetch_buy_details(buy_ids)
            logger.info("Buy details fetched | requested=%s | fetched=%s", len(buy_ids), len(buy_rows))

            buy_by_id = {buy["id"]: buy for buy in buy_rows if buy.get("id")}
            found_buy_ids = list(buy_by_id.keys())
            missing_buy_ids = [bid for bid in buy_ids if bid not in buy_by_id]

            if missing_buy_ids:
                logger.warning("Buys not found in source | missing_count=%s | sample=%s", len(missing_buy_ids), missing_buy_ids[:20])

            lots = []
            if found_buy_ids:
                lots = await self.fetch_lots(found_buy_ids)
            lot_files_count = sum(len(lot.get("Files") or []) for lot in lots)
            logger.info(
                "Lots fetched | buys=%s | lots=%s | lot_files=%s",
                len(found_buy_ids),
                len(lots),
                lot_files_count,
            )

            apps = []
            if found_buy_ids:
                apps = await self.fetch_apps(found_buy_ids)
            app_lots = [app_lot for app in apps for app_lot in (app.get("AppLots") or [])]
            logger.info(
                "Apps fetched | buys=%s | apps=%s | app_lots=%s",
                len(found_buy_ids),
                len(apps),
                len(app_lots),
            )

            plan_ids = unique_ints(
                plan_id
                for lot in lots
                for plan_id in (lot.get("pointList") or [])
            )
            app_plan_ids = unique_ints(
                plan_id
                for app_lot in app_lots
                for plan_id in (app_lot.get("pointList") or [])
            )
            all_plan_ids = unique_ints([*plan_ids, *app_plan_ids])

            plans: list[dict[str, Any]] = []
            if all_plan_ids:
                plans = await self.fetch_plans(all_plan_ids)

            fetched_plan_ids = {int(plan["id"]) for plan in plans if plan.get("id") is not None}
            missing_plan_ids = sorted(set(all_plan_ids) - fetched_plan_ids)

            logger.info(
                "Plans fetched | requested=%s | fetched=%s | missing=%s",
                len(all_plan_ids),
                len(fetched_plan_ids),
                len(missing_plan_ids),
            )
            if missing_plan_ids:
                logger.warning(
                    "Missing plan ids from source | missing_count=%s | sample=%s",
                    len(missing_plan_ids),
                    missing_plan_ids[:20],
                )

            async with self.session_factory() as session:
                if buy_rows:
                    await upsert_trd_buys(session, buy_rows, refresh_token=refresh_token)

                    organizers = [buy["Organizer"] for buy in buy_rows if buy.get("Organizer")]
                    if organizers:
                        await upsert_subjects(session, organizers)

                    await replace_buy_files_batch_from_buys(session, found_buy_ids, buy_rows, refresh_token)
                    logger.info("Buy files batch upserted | buys=%s", len(found_buy_ids))
                    
                    await replace_lots_batch(session, found_buy_ids, lots, refresh_token)
                    logger.info("Lots batch upserted | lots=%s", len(lots))
                    
                    await replace_apps_batch(session, found_buy_ids, apps, refresh_token)
                    logger.info("Apps batch upserted | apps=%s", len(apps))

                lot_ids = [int(lot["id"]) for lot in lots if lot.get("id") is not None]
                await replace_lot_files_batch_from_lots(session, lot_ids, lots, refresh_token)

                if plans:
                    await upsert_plans(session, plans)

                await replace_lot_plan_links(session, lots, refresh_token)
                await replace_app_lot_plan_links(session, app_lots, refresh_token)

                await session.commit()

            async with self.session_factory() as session:
                await mark_done_batch(session, buy_ids)
                await session.commit()

            logger.info(
                "refresh_buy_bundles done | buys_fetched=%s | missing_buys=%s | lots=%s | apps=%s | app_lots=%s | plans=%s | elapsed_ms=%s",
                len(buy_rows),
                len(missing_buy_ids),
                len(lots),
                len(apps),
                len(app_lots),
                len(plans),
                int((time.perf_counter() - started) * 1000),
            )
            return True

        except Exception as exc:
            logger.exception("refresh_buy_bundles failed | buy_ids_count=%s", len(buy_ids))

            async with self.session_factory() as session:
                await mark_retry_batch(session, buy_ids, str(exc))
                await session.commit()

            return False