from __future__ import annotations

import asyncio
import logging
import time

from app.core.config import Settings
from app.core.db import SessionLocal
from app.core.graphql import GraphQLClient
from app.repositories.refresh_queue import claim_batch
from app.services.discovery import DiscoveryService
from app.services.hydrator import HydratorService

logger = logging.getLogger("app.parser")


class ParserService:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.gql = GraphQLClient(settings)
        self.discovery = DiscoveryService(settings, self.gql, SessionLocal)
        self.hydrator = HydratorService(settings, self.gql, SessionLocal)

    async def close(self) -> None:
        await self.gql.close()

    async def run(self) -> None:
        started = time.perf_counter()
        logger.info("Parser run started")

        logger.info(
            "Stage start | stage=bootstrap_interleaved | slice_days=%s",
            self.settings.bootstrap_slice_days,
        )

        bootstrap_slice_no = 0
        while True:
            slice_info = await self.discovery.process_next_bootstrap_slice()
            if slice_info is None:
                logger.info("Bootstrap finished | no more pending slices")
                break

            bootstrap_slice_no += 1
            logger.info(
                "Bootstrap cycle done | cycle=%s | range=%s..%s | enqueued=%s",
                bootstrap_slice_no,
                slice_info["from"],
                slice_info["to"],
                slice_info["enqueued"],
            )

            await self._drain_refresh_queue()

        logger.info("Stage done | stage=bootstrap_interleaved")

        logger.info("Stage start | stage=incremental_buy_updates")
        await self.discovery.enqueue_recent_buy_updates()
        logger.info("Stage done | stage=incremental_buy_updates")

        logger.info("Stage start | stage=incremental_lot_updates")
        await self.discovery.enqueue_recent_lot_updates()
        logger.info("Stage done | stage=incremental_lot_updates")

        logger.info("Stage start | stage=incremental_plan_updates")
        await self.discovery.refresh_recent_plans()
        logger.info("Stage done | stage=incremental_plan_updates")

        logger.info("Stage start | stage=refresh_queue_final")
        await self._drain_refresh_queue()
        logger.info("Stage done | stage=refresh_queue_final")

        logger.info(
            "Parser run finished | elapsed_ms=%s",
            int((time.perf_counter() - started) * 1000),
        )

    async def _drain_refresh_queue(self) -> None:
        sem = asyncio.Semaphore(self.settings.refresh_workers)
        stats = {"batch_no": 0, "total": 0}

        logger.info(
            "Refresh queue draining started | workers=%s",
            self.settings.refresh_workers,
        )

        async def worker():
            while True:
                async with sem:
                    async with SessionLocal() as session:
                        # Каждая пачка небольшая, чтобы не висеть на одном медленном buy_id
                        buy_ids = await claim_batch(session, limit=10)
                        await session.commit()

                    if not buy_ids:
                        return

                    stats["batch_no"] += 1
                    batch_no = stats["batch_no"]
                    stats["total"] += len(buy_ids)

                    logger.info(
                        "Refresh batch claimed | batch_no=%s | claimed=%s | total_processed=%s",
                        batch_no,
                        len(buy_ids),
                        stats["total"],
                    )

                    started = time.perf_counter()
                    ok = await self.hydrator.refresh_buy_bundles(buy_ids)
                    
                    logger.info(
                        "Refresh batch done | batch_no=%s | processed=%s | ok=%s | elapsed_ms=%s",
                        batch_no,
                        len(buy_ids),
                        ok,
                        int((time.perf_counter() - started) * 1000),
                    )

        # Запускаем группу воркеров
        workers = [asyncio.create_task(worker()) for _ in range(self.settings.refresh_workers)]
        await asyncio.gather(*workers)

        logger.info(
            "Refresh queue draining finished | total_batches=%s | total_processed=%s",
            stats["batch_no"],
            stats["total"],
        )