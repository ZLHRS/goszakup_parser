from __future__ import annotations
from botocore.exceptions import ClientError
import asyncio
import logging
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import urljoin

import aioboto3
import httpx
from botocore.config import Config as BotoConfig
from sqlalchemy import BigInteger, Column, DateTime, Float, Integer, MetaData, String, Table, Text, func, text
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.db import SessionLocal
from app.core.graphql import GraphQLClient
from app.core.logging import configure_logging
from app.core.utils import parse_dt, payload_hash

logger = logging.getLogger("goszakup.contract_sync")


def to_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (ValueError, TypeError):
        return None


def to_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


CONTRACTS_BY_BUY_IDS_QUERY = """
query ContractsByBuyIds($buyIds: [Int], $limit: Int!, $after: Int) {
  Contract(filter: {trdBuyId: $buyIds}, limit: $limit, after: $after) {
    id
    parentId
    rootId
    trdBuyId
    trdBuyNumberAnno
    trdBuyNameRu
    trdBuyNameKz
    refAmendmAgreemJustifId
    refContractStatusId
    deleted
    crdate
    lastUpdateDate
    supplierId
    supplierBiin
    supplierBik
    supplierIik
    supplierBankNameKz
    supplierBankNameRu
    supplierLegalAddress
    supplierBillId
    contractNumber
    contractNumberSys
    signReasonDocName
    signReasonDocDate
    trdBuyItogiDatePublic
    customerId
    customerBin
    customerBik
    customerIik
    customerBillId
    customerBankNameKz
    customerBankNameRu
    customerLegalAddress
    paymentsTermsRu
    paymentsTermsKz
    refSubjectTypeId
    refSubjectTypesId
    isGu
    finYear
    refContractAgrFormId
    refContractYearTypeId
    refFinsourceId
    refCurrencyCode
    exchangeRate
    contractSum
    contractSumWnds
    signDate
    ecEndDate
    planExecDate
    faktExecDate
    faktSum
    faktSumWnds
    contractEndDate
    refContractCancelId
    refContractTypeId
    descriptionKz
    descriptionRu
    faktTradeMethodsId
    ecCustomerApprove
    ecSupplierApprove
    contractMs
    treasureReqNum
    treasureReqDate
    treasureNotNum
    treasureNotDate
    withNds
    reportStatus
    reportCreatedAt
    reportSignAt
    enforcement
    systemId
    indexDate
    Supplier {
      pid
      bin
      iin
      name
      nameRu
      nameKz
      fullName
      fullNameRu
      fullNameKz
      email
      phone
    }
    File {
      id
      filePath
      originalName
      nameRu
      nameKz
      indexDate
      systemId
    }
  }
}
"""


@dataclass(slots=True)
class SyncConfig:
    filter_years: list[int]
    filter_ktru_prefixes: list[str]
    target_batch_size: int
    contract_batch_size: int
    contract_refresh_hours: int
    gql_concurrency: int
    download_concurrency: int
    download_timeout: float
    download_retry_count: int
    upload_retry_count: int
    retry_failed_downloads: bool
    file_base_url: str | None
    seaweed_endpoint: str
    seaweed_access_key: str
    seaweed_secret_key: str
    seaweed_bucket: str
    seaweed_region: str
    seaweed_secure: bool
    seaweed_prefix: str

    @classmethod
    def from_env(cls) -> "SyncConfig":
        years = [int(x.strip()) for x in os.getenv("FILTER_YEARS", "2024,2025,2026").split(",") if x.strip()]
        prefixes = [re.sub(r"\D", "", x.strip()) for x in os.getenv("FILTER_KTRU_PREFIXES", "2620,2630,6201,6202,6203,6209,6311,6312,6313,6314,6110,6120,6130,6190,802010,802020,802030").split(",") if x.strip()]
        prefixes = [p for p in prefixes if p]
        if not years:
            raise ValueError("FILTER_YEARS is empty")
        if not prefixes:
            raise ValueError("FILTER_KTRU_PREFIXES is empty")
        return cls(
            filter_years=sorted(set(years)),
            filter_ktru_prefixes=sorted(set(prefixes)),
            target_batch_size=int(os.getenv("SYNC_TARGET_BATCH_SIZE", "200")),
            contract_batch_size=int(os.getenv("SYNC_CONTRACT_BATCH_SIZE", "50")),
            contract_refresh_hours=int(os.getenv("SYNC_CONTRACT_REFRESH_HOURS", "168")),
            gql_concurrency=int(os.getenv("SYNC_GQL_CONCURRENCY", "8")),
            download_concurrency=int(os.getenv("SYNC_DOWNLOAD_CONCURRENCY", "8")),
            download_timeout=float(os.getenv("SYNC_DOWNLOAD_TIMEOUT", "120")),
            download_retry_count=int(os.getenv("SYNC_DOWNLOAD_RETRY_COUNT", "4")),
            upload_retry_count=int(os.getenv("SYNC_UPLOAD_RETRY_COUNT", "4")),
            retry_failed_downloads=os.getenv("SYNC_RETRY_FAILED_DOWNLOADS", "true").lower() in {"1", "true", "yes", "y"},
            file_base_url=(os.getenv("FILE_BASE_URL") or "").strip() or None,
            seaweed_endpoint=os.getenv("SEAWEED_S3_ENDPOINT", "http://127.0.0.1:8333").rstrip("/"),
            seaweed_access_key=os.getenv("SEAWEED_ACCESS_KEY", "admin"),
            seaweed_secret_key=os.getenv("SEAWEED_SECRET_KEY", "adminadmin"),
            seaweed_bucket=os.getenv("SEAWEED_BUCKET", "goszakup-files"),
            seaweed_region=os.getenv("SEAWEED_REGION", "us-east-1"),
            seaweed_secure=os.getenv("SEAWEED_SECURE", "false").lower() in {"1", "true", "yes", "y"},
            seaweed_prefix=(os.getenv("SEAWEED_PREFIX") or "goszakup").strip("/"),
        )


class SeaweedFSClient:
    def __init__(self, cfg: SyncConfig) -> None:
        self.cfg = cfg
        self._session = aioboto3.Session()
        self._client_cm = None
        self.client = None

    async def __aenter__(self) -> "SeaweedFSClient":
        self._client_cm = self._session.client(
            "s3",
            endpoint_url=self.cfg.seaweed_endpoint,
            aws_access_key_id=self.cfg.seaweed_access_key,
            aws_secret_access_key=self.cfg.seaweed_secret_key,
            region_name=self.cfg.seaweed_region,
            use_ssl=self.cfg.seaweed_secure,
            verify=self.cfg.seaweed_secure,
            config=BotoConfig(s3={"addressing_style": "path"}),
        )
        self.client = await self._client_cm.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self._client_cm is not None:
            await self._client_cm.__aexit__(exc_type, exc, tb)

    async def ensure_bucket(self) -> None:
        assert self.client is not None
        try:
            await self.client.head_bucket(Bucket=self.cfg.seaweed_bucket)
            logger.info("Seaweed bucket is available | bucket=%s", self.cfg.seaweed_bucket)
            return
        except ClientError as exc:
            code = (exc.response or {}).get("Error", {}).get("Code", "")
            logger.warning(
                "HeadBucket returned error, trying create_bucket | bucket=%s | code=%s",
                self.cfg.seaweed_bucket,
                code,
            )

        try:
            await self.client.create_bucket(Bucket=self.cfg.seaweed_bucket)
            logger.info("Seaweed bucket created | bucket=%s", self.cfg.seaweed_bucket)
        except ClientError as exc:
            code = (exc.response or {}).get("Error", {}).get("Code", "")
            if code in {"BucketAlreadyExists", "BucketAlreadyOwnedByYou"}:
                logger.info(
                    "Seaweed bucket already exists, continuing | bucket=%s | code=%s",
                    self.cfg.seaweed_bucket,
                    code,
                )
                return
            raise

    async def upload_bytes(self, key: str, content: bytes, content_type: str | None = None) -> str:
        assert self.client is not None
        extra: dict[str, Any] = {}
        if content_type:
            extra["ContentType"] = content_type
        await self.client.put_object(Bucket=self.cfg.seaweed_bucket, Key=key, Body=content, **extra)
        return f"s3://{self.cfg.seaweed_bucket}/{key}"


def _build_target_filter_sql(years: list[int], prefixes: list[str]) -> tuple[str, dict[str, Any]]:
    if not years:
        raise ValueError("years is empty")
    if not prefixes:
        raise ValueError("prefixes is empty")

    prefix_clauses: list[str] = []
    year_clauses: list[str] = []
    params: dict[str, Any] = {}

    for idx, prefix in enumerate(prefixes):
        name = f"prefix_{idx}"
        prefix_clauses.append(f"pp.ref_enstru_code LIKE :{name}")
        params[name] = f"{prefix}%"

    for idx, year in enumerate(sorted(set(years))):
        start_name = f"year_start_{idx}"
        end_name = f"year_end_{idx}"
        year_clauses.append(f"(tb.publish_date >= :{start_name} AND tb.publish_date < :{end_name})")
        params[start_name] = datetime(year, 1, 1, tzinfo=UTC)
        params[end_name] = datetime(year + 1, 1, 1, tzinfo=UTC)

    sql = f"""
        FROM pln_points pp
        JOIN lot_plan_links lpl ON lpl.plan_id = pp.id
        JOIN lots l ON l.id = lpl.lot_id
        JOIN trd_buys tb ON tb.id = l.trd_buy_id
        WHERE tb.publish_date IS NOT NULL
          AND ({' OR '.join(year_clauses)})
          AND ({' OR '.join(prefix_clauses)})
    """
    return sql, params


TARGET_BUYS_TEMP_TABLE = "tmp_sync_target_buys"


async def configure_sync_session(session: AsyncSession) -> None:
    await session.execute(text("SET application_name = 'goszakup_contract_sync'"))
    await session.execute(text("SET max_parallel_workers_per_gather = 0"))
    await session.execute(text("SET enable_hashagg = off"))
    await session.execute(text("SET work_mem = '16MB'"))


async def prepare_target_buys_temp_table(session: AsyncSession, cfg: SyncConfig, *, purpose: str) -> None:
    logger.info("Preparing target tenders | purpose=%s", purpose)
    await configure_sync_session(session)
    filter_sql, extra_params = _build_target_filter_sql(cfg.filter_years, cfg.filter_ktru_prefixes)

    await session.execute(text(f"DROP TABLE IF EXISTS {TARGET_BUYS_TEMP_TABLE}"))
    await session.execute(
        text(
            f"""
            CREATE TEMP TABLE {TARGET_BUYS_TEMP_TABLE} (
                id BIGINT PRIMARY KEY
            ) ON COMMIT PRESERVE ROWS
            """
        )
    )
    await session.execute(
        text(
            f"""
            INSERT INTO {TARGET_BUYS_TEMP_TABLE}(id)
            SELECT DISTINCT tb.id
            {filter_sql}
            """
        ),
        {"years": cfg.filter_years, **extra_params},
    )
    await session.execute(text(f"ANALYZE {TARGET_BUYS_TEMP_TABLE}"))
    target_count = int((await session.execute(text(f"SELECT COUNT(*) FROM {TARGET_BUYS_TEMP_TABLE}"))).scalar_one())
    logger.info("Prepared target tenders | purpose=%s | target_count=%s", purpose, target_count)


async def bootstrap_schema(session: AsyncSession) -> None:
    statements = [
        "ALTER TABLE file_trd_buy ADD COLUMN IF NOT EXISTS seaweedfs TEXT NULL",
        "ALTER TABLE file_trd_buy ADD COLUMN IF NOT EXISTS status_download TEXT NOT NULL DEFAULT 'pending'",
        "ALTER TABLE file_lots ADD COLUMN IF NOT EXISTS seaweedfs TEXT NULL",
        "ALTER TABLE file_lots ADD COLUMN IF NOT EXISTS status_download TEXT NOT NULL DEFAULT 'pending'",
        """
        CREATE TABLE IF NOT EXISTS contracts (
            id BIGINT PRIMARY KEY,
            trd_buy_id BIGINT NOT NULL REFERENCES trd_buys(id) ON DELETE CASCADE,
            parent_id BIGINT NULL,
            root_id BIGINT NULL,
            contract_number TEXT NULL,
            contract_number_sys TEXT NULL,
            supplier_id BIGINT NULL,
            supplier_biin TEXT NULL,
            supplier_name TEXT NULL,
            ref_contract_status_id INTEGER NULL,
            deleted INTEGER NULL,
            sign_date TIMESTAMPTZ NULL,
            last_update_date TIMESTAMPTZ NULL,
            contract_sum DOUBLE PRECISION NULL,
            contract_sum_wnds DOUBLE PRECISION NULL,
            fakt_sum DOUBLE PRECISION NULL,
            fakt_sum_wnds DOUBLE PRECISION NULL,
            system_id BIGINT NULL,
            index_date TIMESTAMPTZ NULL,
            source_hash VARCHAR(64) NOT NULL,
            payload JSONB NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_contracts_trd_buy_id ON contracts(trd_buy_id)",
        "CREATE INDEX IF NOT EXISTS ix_contracts_updated_at ON contracts(updated_at)",
        """
        CREATE TABLE IF NOT EXISTS file_contracts (
            id BIGSERIAL PRIMARY KEY,
            contract_id BIGINT NOT NULL REFERENCES contracts(id) ON DELETE CASCADE,
            source_file_id BIGINT NOT NULL,
            file_path TEXT NULL,
            original_name TEXT NULL,
            name_ru TEXT NULL,
            name_kz TEXT NULL,
            index_date TIMESTAMPTZ NULL,
            system_id BIGINT NULL,
            seaweedfs TEXT NULL,
            status_download TEXT NOT NULL DEFAULT 'pending',
            source_hash VARCHAR(64) NOT NULL,
            payload JSONB NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_file_contracts UNIQUE (contract_id, source_file_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_file_trd_buy_status_download ON file_trd_buy(status_download)",
        "CREATE INDEX IF NOT EXISTS ix_file_lots_status_download ON file_lots(status_download)",
        "CREATE INDEX IF NOT EXISTS ix_file_contracts_status_download ON file_contracts(status_download)",
        "CREATE INDEX IF NOT EXISTS ix_file_contracts_contract_id ON file_contracts(contract_id)",
        "CREATE INDEX IF NOT EXISTS ix_pln_points_ref_enstru_code_like ON pln_points (ref_enstru_code text_pattern_ops)",
        "CREATE INDEX IF NOT EXISTS ix_lot_plan_links_plan_id_lot_id ON lot_plan_links(plan_id, lot_id)",
        "CREATE INDEX IF NOT EXISTS ix_trd_buys_publish_date_id ON trd_buys(publish_date, id)",
        "CREATE INDEX IF NOT EXISTS ix_file_trd_buy_trd_buy_id_id ON file_trd_buy(trd_buy_id, id)",
        "CREATE INDEX IF NOT EXISTS ix_file_lots_lot_id_id ON file_lots(lot_id, id)",
        "CREATE INDEX IF NOT EXISTS ix_contracts_trd_buy_id_id ON contracts(trd_buy_id, id)",
        "CREATE INDEX IF NOT EXISTS ix_file_contracts_contract_id_id ON file_contracts(contract_id, id)",
    ]
    for statement in statements:
        await session.execute(text(statement))
    await session.commit()
    logger.info("Schema bootstrap completed")


metadata = MetaData()
contracts_table = Table(
    "contracts",
    metadata,
    Column("id", BigInteger),
    Column("trd_buy_id", BigInteger),
    Column("parent_id", BigInteger),
    Column("root_id", BigInteger),
    Column("contract_number", Text),
    Column("contract_number_sys", Text),
    Column("supplier_id", BigInteger),
    Column("supplier_biin", String),
    Column("supplier_name", Text),
    Column("ref_contract_status_id", Integer),
    Column("deleted", Integer),
    Column("sign_date", DateTime(timezone=True)),
    Column("last_update_date", DateTime(timezone=True)),
    Column("contract_sum", Float),
    Column("contract_sum_wnds", Float),
    Column("fakt_sum", Float),
    Column("fakt_sum_wnds", Float),
    Column("system_id", BigInteger),
    Column("index_date", DateTime(timezone=True)),
    Column("source_hash", String(64)),
    Column("payload", JSONB),
    Column("updated_at", DateTime(timezone=True)),
)
file_contracts_table = Table(
    "file_contracts",
    metadata,
    Column("id", BigInteger),
    Column("contract_id", BigInteger),
    Column("source_file_id", BigInteger),
    Column("file_path", Text),
    Column("original_name", Text),
    Column("name_ru", Text),
    Column("name_kz", Text),
    Column("index_date", DateTime(timezone=True)),
    Column("system_id", BigInteger),
    Column("seaweedfs", Text),
    Column("status_download", Text),
    Column("source_hash", String(64)),
    Column("payload", JSONB),
    Column("updated_at", DateTime(timezone=True)),
)


async def count_total_target_tenders(session: AsyncSession, cfg: SyncConfig) -> int:
    await prepare_target_buys_temp_table(session, cfg, purpose="count total target tenders")
    result = await session.execute(text(f"SELECT COUNT(*) FROM {TARGET_BUYS_TEMP_TABLE}"))
    return int(result.scalar_one())


async def count_tenders_needing_enrichment(session: AsyncSession, cfg: SyncConfig) -> int:
    await prepare_target_buys_temp_table(session, cfg, purpose="count tenders needing enrichment")
    refresh_before = datetime.now(UTC) - timedelta(hours=cfg.contract_refresh_hours)
    stmt = text(
        f"""
        SELECT COUNT(*)
        FROM (
            SELECT tb.id
            FROM {TARGET_BUYS_TEMP_TABLE} tb
            LEFT JOIN contracts c ON c.trd_buy_id = tb.id
            GROUP BY tb.id
            HAVING COUNT(c.id) = 0 OR MAX(c.updated_at) < :refresh_before
        ) q
        """
    )
    result = await session.execute(stmt, {"refresh_before": refresh_before})
    return int(result.scalar_one())


async def iter_tender_ids_for_enrichment(session: AsyncSession, cfg: SyncConfig):
    refresh_before = datetime.now(UTC) - timedelta(hours=cfg.contract_refresh_hours)
    last_id = 0
    while True:
        stmt = text(
            f"""
            SELECT tb.id
            FROM {TARGET_BUYS_TEMP_TABLE} tb
            LEFT JOIN contracts c ON c.trd_buy_id = tb.id
            WHERE tb.id > :last_id
            GROUP BY tb.id
            HAVING COUNT(c.id) = 0 OR MAX(c.updated_at) < :refresh_before
            ORDER BY tb.id
            LIMIT :limit
            """
        )
        params = {
            "last_id": last_id,
            "limit": cfg.target_batch_size,
            "refresh_before": refresh_before,
        }
        rows = (await session.execute(stmt, params)).scalars().all()
        if not rows:
            break
        for tender_id in rows:
            yield int(tender_id)
        last_id = int(rows[-1])


def _contract_row(item: dict[str, Any]) -> dict[str, Any]:
    supplier = item.get("Supplier") or {}
    supplier_name = (
        supplier.get("fullNameRu")
        or supplier.get("fullName")
        or supplier.get("nameRu")
        or supplier.get("name")
        or supplier.get("nameKz")
    )
    return {
        "id": to_int(item["id"]),
        "trd_buy_id": to_int(item.get("trdBuyId")),
        "parent_id": to_int(item.get("parentId")),
        "root_id": to_int(item.get("rootId")),
        "contract_number": item.get("contractNumber"),
        "contract_number_sys": item.get("contractNumberSys"),
        "supplier_id": to_int(item.get("supplierId")),
        "supplier_biin": item.get("supplierBiin"),
        "supplier_name": supplier_name,
        "ref_contract_status_id": to_int(item.get("refContractStatusId")),
        "deleted": to_int(item.get("deleted")),
        "sign_date": parse_dt(item.get("signDate")),
        "last_update_date": parse_dt(item.get("lastUpdateDate")),
        "contract_sum": to_float(item.get("contractSum")),
        "contract_sum_wnds": to_float(item.get("contractSumWnds")),
        "fakt_sum": to_float(item.get("faktSum")),
        "fakt_sum_wnds": to_float(item.get("faktSumWnds")),
        "system_id": to_int(item.get("systemId")),
        "index_date": parse_dt(item.get("indexDate")),
        "source_hash": payload_hash(item),
        "payload": item,
        "updated_at": datetime.now(UTC),
    }


def _contract_file_row(contract_id: int, file_item: dict[str, Any]) -> dict[str, Any]:
    return {
        "contract_id": contract_id,
        "source_file_id": to_int(file_item["id"]),
        "file_path": file_item.get("filePath"),
        "original_name": file_item.get("originalName"),
        "name_ru": file_item.get("nameRu"),
        "name_kz": file_item.get("nameKz"),
        "index_date": parse_dt(file_item.get("indexDate")),
        "system_id": to_int(file_item.get("systemId")),
        "seaweedfs": None,
        "status_download": "pending",
        "source_hash": payload_hash(file_item),
        "payload": file_item,
        "updated_at": datetime.now(UTC),
    }


async def upsert_contracts(session: AsyncSession, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    stmt = pg_insert(contracts_table).values(rows)
    update_cols = {
        "trd_buy_id": stmt.excluded.trd_buy_id,
        "parent_id": stmt.excluded.parent_id,
        "root_id": stmt.excluded.root_id,
        "contract_number": stmt.excluded.contract_number,
        "contract_number_sys": stmt.excluded.contract_number_sys,
        "supplier_id": stmt.excluded.supplier_id,
        "supplier_biin": stmt.excluded.supplier_biin,
        "supplier_name": stmt.excluded.supplier_name,
        "ref_contract_status_id": stmt.excluded.ref_contract_status_id,
        "deleted": stmt.excluded.deleted,
        "sign_date": stmt.excluded.sign_date,
        "last_update_date": stmt.excluded.last_update_date,
        "contract_sum": stmt.excluded.contract_sum,
        "contract_sum_wnds": stmt.excluded.contract_sum_wnds,
        "fakt_sum": stmt.excluded.fakt_sum,
        "fakt_sum_wnds": stmt.excluded.fakt_sum_wnds,
        "system_id": stmt.excluded.system_id,
        "index_date": stmt.excluded.index_date,
        "source_hash": stmt.excluded.source_hash,
        "payload": stmt.excluded.payload,
        "updated_at": stmt.excluded.updated_at,
    }
    stmt = stmt.on_conflict_do_update(index_elements=[contracts_table.c.id], set_=update_cols)
    await session.execute(stmt)
    return len(rows)


async def upsert_contract_files(session: AsyncSession, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    stmt = pg_insert(file_contracts_table).values(rows)
    update_cols = {
        "file_path": stmt.excluded.file_path,
        "original_name": stmt.excluded.original_name,
        "name_ru": stmt.excluded.name_ru,
        "name_kz": stmt.excluded.name_kz,
        "index_date": stmt.excluded.index_date,
        "system_id": stmt.excluded.system_id,
        "source_hash": stmt.excluded.source_hash,
        "payload": stmt.excluded.payload,
        "updated_at": stmt.excluded.updated_at,
    }
    stmt = stmt.on_conflict_do_update(
        index_elements=[file_contracts_table.c.contract_id, file_contracts_table.c.source_file_id],
        set_=update_cols,
    )
    await session.execute(stmt)
    return len(rows)


async def fetch_contracts_for_buy_ids(gql: GraphQLClient, buy_ids: list[int]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    async for page in gql.paginate(
        query=CONTRACTS_BY_BUY_IDS_QUERY,
        list_key="Contract",
        variables={"buyIds": buy_ids},
    ):
        rows.extend(page)
    return rows


async def enrich_contracts(cfg: SyncConfig) -> None:
    gql = GraphQLClient(settings)
    semaphore = asyncio.Semaphore(cfg.gql_concurrency)
    discovered_contracts = 0
    discovered_files = 0

    async def worker(batch_buy_ids: list[int]) -> tuple[int, int]:
        async with semaphore:
            contract_items = await fetch_contracts_for_buy_ids(gql, batch_buy_ids)
        contract_rows: list[dict[str, Any]] = []
        file_rows: list[dict[str, Any]] = []
        seen_contract_ids: set[int] = set()
        seen_file_keys: set[tuple[int, int]] = set()
        for item in contract_items:
            contract_id = int(item["id"])
            if contract_id not in seen_contract_ids:
                contract_rows.append(_contract_row(item))
                seen_contract_ids.add(contract_id)
            file_item = item.get("File")
            if file_item and file_item.get("id") is not None:
                key = (contract_id, int(file_item["id"]))
                if key not in seen_file_keys:
                    file_rows.append(_contract_file_row(contract_id, file_item))
                    seen_file_keys.add(key)

        async with SessionLocal() as session:
            if contract_rows:
                await upsert_contracts(session, contract_rows)
            if file_rows:
                await upsert_contract_files(session, file_rows)
            await session.commit()

        logger.info(
            "Contract enrichment batch done | tender_batch=%s | contracts=%s | contract_files=%s",
            len(batch_buy_ids),
            len(contract_rows),
            len(file_rows),
        )
        return len(contract_rows), len(file_rows)

    try:
        pending_tasks: set[asyncio.Task[tuple[int, int]]] = set()
        batch: list[int] = []
        async with SessionLocal() as session:
            await prepare_target_buys_temp_table(session, cfg, purpose="contract enrichment")
            async for tender_id in iter_tender_ids_for_enrichment(session, cfg):
                batch.append(tender_id)
                if len(batch) >= cfg.contract_batch_size:
                    pending_tasks.add(asyncio.create_task(worker(batch[:])))
                    batch.clear()
                    if len(pending_tasks) >= cfg.gql_concurrency:
                        done, pending_tasks = await asyncio.wait(pending_tasks, return_when=asyncio.FIRST_COMPLETED)
                        for task in done:
                            contracts_count, files_count = task.result()
                            discovered_contracts += contracts_count
                            discovered_files += files_count
            if batch:
                pending_tasks.add(asyncio.create_task(worker(batch[:])))
            if pending_tasks:
                for task in asyncio.as_completed(pending_tasks):
                    contracts_count, files_count = await task
                    discovered_contracts += contracts_count
                    discovered_files += files_count
    finally:
        await gql.close()

    logger.info(
        "Contract enrichment finished | discovered_contracts=%s | discovered_contract_files=%s",
        discovered_contracts,
        discovered_files,
    )


def build_file_url(file_path: str | None, cfg: SyncConfig) -> str | None:
    if not file_path:
        return None
    if file_path.startswith("http://") or file_path.startswith("https://"):
        return file_path
    if not cfg.file_base_url:
        return None
    return urljoin(cfg.file_base_url.rstrip("/") + "/", file_path.lstrip("/"))


@dataclass(slots=True)
class PendingFile:
    table_name: str
    row_id: int
    owner_id: int
    source_file_id: int
    file_path: str | None
    original_name: str | None
    name_ru: str | None
    name_kz: str | None


async def count_pending_files(session: AsyncSession, cfg: SyncConfig, table_name: str) -> int:
    status_clause = "status_download = 'pending'"
    if cfg.retry_failed_downloads:
        status_clause = "status_download IN ('pending', 'failed')"

    if table_name == "file_trd_buy":
        sql = f"""
        SELECT COUNT(*)
        FROM file_trd_buy f
        JOIN {TARGET_BUYS_TEMP_TABLE} tb ON tb.id = f.trd_buy_id
        WHERE {status_clause}
          AND COALESCE(f.seaweedfs, '') = ''
        """
    elif table_name == "file_lots":
        sql = f"""
        SELECT COUNT(*)
        FROM file_lots f
        JOIN lots l ON l.id = f.lot_id
        JOIN {TARGET_BUYS_TEMP_TABLE} tb ON tb.id = l.trd_buy_id
        WHERE {status_clause}
          AND COALESCE(f.seaweedfs, '') = ''
        """
    elif table_name == "file_contracts":
        sql = f"""
        SELECT COUNT(*)
        FROM file_contracts f
        JOIN contracts c ON c.id = f.contract_id
        JOIN {TARGET_BUYS_TEMP_TABLE} tb ON tb.id = c.trd_buy_id
        WHERE {status_clause}
          AND COALESCE(f.seaweedfs, '') = ''
        """
    else:
        raise ValueError(f"Unsupported table_name={table_name}")

    result = await session.execute(text(sql))
    return int(result.scalar_one())


async def iter_pending_files(session: AsyncSession, cfg: SyncConfig, table_name: str):
    status_clause = "status_download = 'pending'"
    if cfg.retry_failed_downloads:
        status_clause = "status_download IN ('pending', 'failed')"

    last_row_id = 0
    while True:
        if table_name == "file_trd_buy":
            sql = f"""
            SELECT f.id, f.trd_buy_id AS owner_id, f.source_file_id, f.file_path, f.original_name, f.name_ru, f.name_kz
            FROM file_trd_buy f
            JOIN {TARGET_BUYS_TEMP_TABLE} tb ON tb.id = f.trd_buy_id
            WHERE f.id > :last_row_id
              AND {status_clause}
              AND COALESCE(f.seaweedfs, '') = ''
            ORDER BY f.id
            LIMIT :limit
            """
        elif table_name == "file_lots":
            sql = f"""
            SELECT f.id, f.lot_id AS owner_id, f.source_file_id, f.file_path, f.original_name, f.name_ru, f.name_kz
            FROM file_lots f
            JOIN lots l ON l.id = f.lot_id
            JOIN {TARGET_BUYS_TEMP_TABLE} tb ON tb.id = l.trd_buy_id
            WHERE f.id > :last_row_id
              AND {status_clause}
              AND COALESCE(f.seaweedfs, '') = ''
            ORDER BY f.id
            LIMIT :limit
            """
        elif table_name == "file_contracts":
            sql = f"""
            SELECT f.id, f.contract_id AS owner_id, f.source_file_id, f.file_path, f.original_name, f.name_ru, f.name_kz
            FROM file_contracts f
            JOIN contracts c ON c.id = f.contract_id
            JOIN {TARGET_BUYS_TEMP_TABLE} tb ON tb.id = c.trd_buy_id
            WHERE f.id > :last_row_id
              AND {status_clause}
              AND COALESCE(f.seaweedfs, '') = ''
            ORDER BY f.id
            LIMIT :limit
            """
        else:
            raise ValueError(f"Unsupported table_name={table_name}")

        rows = await session.execute(
            text(sql),
            {"last_row_id": last_row_id, "limit": cfg.target_batch_size},
        )
        batch = rows.mappings().all()
        if not batch:
            break
        for row in batch:
            yield PendingFile(
                table_name=table_name,
                row_id=int(row["id"]),
                owner_id=int(row["owner_id"]),
                source_file_id=int(row["source_file_id"]),
                file_path=row["file_path"],
                original_name=row["original_name"],
                name_ru=row["name_ru"],
                name_kz=row["name_kz"],
            )
        last_row_id = int(batch[-1]["id"])


def _safe_filename(value: str | None) -> str:
    if not value:
        return "file.bin"
    cleaned = re.sub(r"[^A-Za-z0-9._\-]+", "_", value).strip("._")
    return cleaned or "file.bin"


def _seaweed_key(file: PendingFile, cfg: SyncConfig) -> str:
    logical_group = {
        "file_trd_buy": "trd_buy",
        "file_lots": "lot",
        "file_contracts": "contract",
    }[file.table_name]
    filename = _safe_filename(file.original_name or file.name_ru or file.name_kz)
    return str(PurePosixPath(cfg.seaweed_prefix) / logical_group / str(file.owner_id) / f"{file.source_file_id}_{filename}")


async def mark_download_result(session: AsyncSession, file: PendingFile, *, status: str, seaweedfs: str | None) -> None:
    stmt = text(
        f"UPDATE {file.table_name} SET status_download = :status, seaweedfs = :seaweedfs, updated_at = NOW() WHERE id = :row_id"
    )
    await session.execute(stmt, {"status": status, "seaweedfs": seaweedfs, "row_id": file.row_id})
    await session.commit()


async def download_and_upload_file(
    http_client: httpx.AsyncClient,
    seaweed: SeaweedFSClient,
    cfg: SyncConfig,
    file: PendingFile,
) -> tuple[str, str | None]:
    url = build_file_url(file.file_path, cfg)
    if not url:
        logger.error(
            "File skipped: cannot build URL | table=%s | row_id=%s | source_file_id=%s | file_path=%s",
            file.table_name,
            file.row_id,
            file.source_file_id,
            file.file_path,
        )
        return "failed", None

    content: bytes | None = None
    content_type: str | None = None
    last_error: Exception | None = None

    for attempt in range(1, cfg.download_retry_count + 1):
        try:
            response = await http_client.get(url)
            response.raise_for_status()
            content = response.content
            content_type = response.headers.get("content-type")
            break
        except Exception as exc:
            last_error = exc
            logger.warning(
                "Download failed | table=%s | row_id=%s | attempt=%s/%s | url=%s | error=%s",
                file.table_name,
                file.row_id,
                attempt,
                cfg.download_retry_count,
                url,
                exc,
            )
            if attempt < cfg.download_retry_count:
                await asyncio.sleep(min(5 * attempt, 15))

    if content is None:
        logger.error(
            "Download permanently failed | table=%s | row_id=%s | source_file_id=%s | error=%s",
            file.table_name,
            file.row_id,
            file.source_file_id,
            last_error,
        )
        return "failed", None

    key = _seaweed_key(file, cfg)
    for attempt in range(1, cfg.upload_retry_count + 1):
        try:
            seaweed_path = await seaweed.upload_bytes(key, content, content_type)
            return "downloaded", seaweed_path
        except Exception as exc:
            last_error = exc
            logger.warning(
                "Upload failed | table=%s | row_id=%s | attempt=%s/%s | key=%s | error=%s",
                file.table_name,
                file.row_id,
                attempt,
                cfg.upload_retry_count,
                key,
                exc,
            )
            if attempt < cfg.upload_retry_count:
                await asyncio.sleep(min(5 * attempt, 15))

    logger.error(
        "Upload permanently failed | table=%s | row_id=%s | source_file_id=%s | error=%s",
        file.table_name,
        file.row_id,
        file.source_file_id,
        last_error,
    )
    return "failed", None


async def process_file_table(table_name: str, cfg: SyncConfig, seaweed: SeaweedFSClient) -> tuple[int, int]:
    semaphore = asyncio.Semaphore(cfg.download_concurrency)
    downloaded = 0
    failed = 0

    async with httpx.AsyncClient(
        timeout=httpx.Timeout(cfg.download_timeout, connect=20.0),
        headers={"Authorization": f"Bearer {settings.gql_token}"},
        follow_redirects=True,
    ) as http_client:

        async def worker(file: PendingFile) -> tuple[str, int]:
            async with semaphore:
                status, seaweedfs_path = await download_and_upload_file(http_client, seaweed, cfg, file)
                async with SessionLocal() as session:
                    await mark_download_result(session, file, status=status, seaweedfs=seaweedfs_path)
                return status, file.row_id

        async with SessionLocal() as session:
            await prepare_target_buys_temp_table(session, cfg, purpose=f"download scan:{table_name}")
            pending_total = await count_pending_files(session, cfg, table_name)
            logger.info("Pending files ready | table=%s | pending=%s", table_name, pending_total)
            tasks: set[asyncio.Task[tuple[str, int]]] = set()
            async for pending in iter_pending_files(session, cfg, table_name):
                tasks.add(asyncio.create_task(worker(pending)))
                if len(tasks) >= cfg.download_concurrency * 4:
                    done, tasks = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        status, _ = task.result()
                        if status == "downloaded":
                            downloaded += 1
                        else:
                            failed += 1
            if tasks:
                for task in asyncio.as_completed(tasks):
                    status, _ = await task
                    if status == "downloaded":
                        downloaded += 1
                    else:
                        failed += 1

    logger.info(
        "File table done | table=%s | downloaded=%s | failed=%s",
        table_name,
        downloaded,
        failed,
    )
    return downloaded, failed


async def log_counts(cfg: SyncConfig) -> None:
    async with SessionLocal() as session:
        total_targets = await count_total_target_tenders(session, cfg)
        needs_enrichment = await count_tenders_needing_enrichment(session, cfg)
        pending_buy_files = await count_pending_files(session, cfg, "file_trd_buy")
        pending_lot_files = await count_pending_files(session, cfg, "file_lots")
        pending_contract_files = await count_pending_files(session, cfg, "file_contracts")
    logger.info(
        "Sync counters | total_target_tenders=%s | tenders_requiring_contract_enrichment=%s | pending_tender_files=%s | pending_lot_files=%s | pending_contract_files=%s",
        total_targets,
        needs_enrichment,
        pending_buy_files,
        pending_lot_files,
        pending_contract_files,
    )


async def main() -> None:
    cfg = SyncConfig.from_env()
    configure_logging(settings.log_level)

    logger.info(
        "Starting contracts/file sync | years=%s | ktru_prefixes=%s | gql_concurrency=%s | download_concurrency=%s",
        cfg.filter_years,
        cfg.filter_ktru_prefixes,
        cfg.gql_concurrency,
        cfg.download_concurrency,
    )

    logger.info("Stage 1/4: bootstrap schema")
    async with SessionLocal() as session:
        await bootstrap_schema(session)

    logger.info("Stage 2/4: contract enrichment")
    await enrich_contracts(cfg)

    logger.info("Stage 3/4: connecting to SeaweedFS")
    async with SeaweedFSClient(cfg) as seaweed:
        logger.info("Stage 3.1/4: ensuring bucket exists")
        await seaweed.ensure_bucket()
        total_downloaded = 0
        total_failed = 0
        for table_name in ("file_trd_buy", "file_lots", "file_contracts"):
            logger.info("Stage 3.2/4: processing table=%s", table_name)
            downloaded, failed = await process_file_table(table_name, cfg, seaweed)
            total_downloaded += downloaded
            total_failed += failed

    logger.info(
        "Stage 4/4: finished | total_downloaded=%s | total_failed=%s",
        total_downloaded,
        total_failed,
    )


if __name__ == "__main__":
    asyncio.run(main())
