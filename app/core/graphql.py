from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from typing import Any

import httpx

from app.core.config import Settings

logger = logging.getLogger("app.graphql")
PAGE_LIMIT = 200


class GraphQLError(RuntimeError):
    pass


def _operation_name(query: str) -> str:
    first = " ".join(query.strip().split())
    if first.startswith("query "):
        chunk = first[len("query "):]
        return chunk.split("(")[0].split("{")[0].strip() or "anonymous_query"
    return "anonymous_query"


def _compact_variables(variables: dict[str, Any]) -> str:
    try:
        raw = json.dumps(variables, ensure_ascii=False, default=str)
    except Exception:
        raw = str(variables)
    return raw[:1000] + "...<truncated>" if len(raw) > 1000 else raw


class GraphQLClient:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=10.0, read=45.0, write=20.0, pool=20.0),
            http2=settings.http2,
            limits=httpx.Limits(
                max_connections=settings.http_max_connections,
                max_keepalive_connections=settings.http_max_keepalive_connections,
            ),
            headers={
                "Authorization": f"Bearer {settings.gql_token}",
                "Content-Type": "application/json",
            },
        )

    async def close(self) -> None:
        await self.client.aclose()

    async def execute(self, query: str, variables: dict[str, Any]) -> dict[str, Any]:
        operation = _operation_name(query)
        compact_vars = _compact_variables(variables)
        last_error: Exception | None = None

        for attempt in range(1, self.settings.retry_count + 1):
            started = time.perf_counter()
            try:
                logger.debug(
                    "GraphQL request start | op=%s | attempt=%s | vars=%s",
                    operation,
                    attempt,
                    compact_vars,
                )

                response = await self.client.post(
                    self.settings.gql_url,
                    json={"query": query, "variables": variables},
                )
                elapsed_ms = int((time.perf_counter() - started) * 1000)
                response.raise_for_status()

                payload = response.json()

                if payload.get("errors"):
                    err_text = json.dumps(payload["errors"], ensure_ascii=False)
                    logger.error(
                        "GraphQL logical error | op=%s | attempt=%s | elapsed_ms=%s | errors=%s",
                        operation,
                        attempt,
                        elapsed_ms,
                        err_text,
                    )

                    # schema/query validation errors не ретраим
                    if any(
                        "Cannot query field" in (err.get("message") or "")
                        or "Unknown argument" in (err.get("message") or "")
                        or "Unknown type" in (err.get("message") or "")
                        for err in payload["errors"]
                    ):
                        raise GraphQLError(err_text)

                    raise GraphQLError(err_text)

                logger.debug(
                    "GraphQL request done | op=%s | attempt=%s | status=%s | elapsed_ms=%s",
                    operation,
                    attempt,
                    response.status_code,
                    elapsed_ms,
                )
                return payload["data"]

            except GraphQLError:
                raise
            except httpx.HTTPError as exc:
                elapsed_ms = int((time.perf_counter() - started) * 1000)
                last_error = exc
                logger.warning(
                    "GraphQL network error | op=%s | attempt=%s/%s | type=%s | elapsed_ms=%s | msg=%s",
                    operation,
                    attempt,
                    self.settings.retry_count,
                    type(exc).__name__,
                    elapsed_ms,
                    str(exc),
                )
                if attempt < self.settings.retry_count:
                    await asyncio.sleep(attempt * 1.5)
            except Exception as exc:
                elapsed_ms = int((time.perf_counter() - started) * 1000)
                last_error = exc
                logger.exception(
                    "GraphQL request failed | op=%s | attempt=%s | elapsed_ms=%s | vars=%s",
                    operation,
                    attempt,
                    elapsed_ms,
                    compact_vars,
                )
                if attempt < self.settings.retry_count:
                    await asyncio.sleep(attempt * 1.5)

        raise GraphQLError(f"GraphQL failed after retries: {last_error!r}")

    async def paginate(
        self,
        *,
        query: str,
        list_key: str,
        variables: dict[str, Any],
    ) -> AsyncIterator[list[dict[str, Any]]]:
        operation = _operation_name(query)
        after: int | None = None
        page_no = 0
        total_rows = 0

        while True:
            current = dict(variables)
            current["limit"] = PAGE_LIMIT
            current["after"] = after

            page_no += 1
            logger.debug(
                "GraphQL page start | op=%s | page=%s | after=%s | list_key=%s",
                operation,
                page_no,
                after,
                list_key,
            )

            data = await self.execute(query, current)
            rows = data.get(list_key) or []
            row_count = len(rows)
            total_rows += row_count
            last_id = rows[-1]["id"] if rows else None

            logger.debug(
                "GraphQL page done | op=%s | page=%s | rows=%s | total_rows=%s | next_after=%s",
                operation,
                page_no,
                row_count,
                total_rows,
                last_id,
            )

            if not rows:
                logger.debug(
                    "GraphQL pagination finished | op=%s | pages=%s | total_rows=%s",
                    operation,
                    page_no,
                    total_rows,
                )
                break

            yield rows

            if len(rows) < PAGE_LIMIT:
                logger.debug(
                    "GraphQL pagination complete | op=%s | pages=%s | total_rows=%s | reason=last_page",
                    operation,
                    page_no,
                    total_rows,
                )
                break

            after = rows[-1]["id"]