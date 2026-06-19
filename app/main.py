from __future__ import annotations

import asyncio
import logging

from app.core.config import settings
from app.core.logging import configure_logging
from app.services.parser import ParserService

logger = logging.getLogger("app.main")


async def main() -> None:
    configure_logging(settings.log_level)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)

    logger.info("Starting parser")
    logger.info(
        "Config | gql_url=%s | refresh=%s | gql_init=%s | gql_heavy_init=%s | gql_min=%s | gql_max=%s | bootstrap_from=%s",
        settings.gql_url,
        settings.refresh_workers,
        settings.gql_initial_concurrency,
        settings.gql_heavy_initial_concurrency,
        settings.gql_min_concurrency,
        settings.gql_max_concurrency,
        settings.bootstrap_from.isoformat(),
    )

    parser = ParserService(settings)
    try:
        await parser.run()
    finally:
        await parser.close()

    logger.info("Parser finished")


if __name__ == "__main__":
    asyncio.run(main())