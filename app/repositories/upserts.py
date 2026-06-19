from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any, Sequence
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.utils import parse_dt, payload_hash
from app.models.entities import (
    AppLotPlanLink,
    FileLot,
    FileTrdBuy,
    Lot,
    LotPlanLink,
    PlnPoint,
    Subject,
    TrdApp,
    TrdAppLot,
    TrdBuy,
)

logger = logging.getLogger("app.upserts")


def _now() -> datetime:
    return datetime.now(tz=UTC)


def _subject_row(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "pid": item["pid"],
        "bin": item.get("bin"),
        "iin": item.get("iin"),
        "inn": item.get("inn"),
        "unp": item.get("unp"),
        "name": item.get("name"),
        "name_ru": item.get("nameRu"),
        "name_kz": item.get("nameKz"),
        "full_name": item.get("fullName"),
        "full_name_ru": item.get("fullNameRu"),
        "full_name_kz": item.get("fullNameKz"),
        "email": item.get("email"),
        "phone": item.get("phone"),
        "website": item.get("website"),
        "country_code": item.get("countryCode"),
        "kato_list": item.get("katoList") or [],
        "qvazi": item.get("qvazi"),
        "customer": item.get("customer"),
        "organizer": item.get("organizer"),
        "supplier": item.get("supplier"),
        "type_supplier": item.get("typeSupplier"),
        "krp_code": item.get("krpCode"),
        "year": item.get("year"),
        "mark_resident": item.get("markResident"),
        "last_update_date": parse_dt(item.get("lastUpdateDate")),
        "index_date": parse_dt(item.get("indexDate")),
        "system_id": item.get("systemId"),
        "source_hash": payload_hash(item),
        "payload": item,
        "updated_at": _now(),
    }


def _buy_row(item: dict[str, Any], refresh_token: UUID | None = None) -> dict[str, Any]:
    return {
        "id": item["id"],
        "number_anno": item.get("numberAnno"),
        "name_ru": item.get("nameRu"),
        "name_kz": item.get("nameKz"),
        "total_sum": item.get("totalSum"),
        "count_lots": item.get("countLots"),
        "ref_trade_methods_id": item.get("refTradeMethodsId"),
        "ref_subject_type_id": item.get("refSubjectTypeId"),
        "customer_bin": item.get("customerBin"),
        "customer_pid": item.get("customerPid"),
        "customer_name_ru": item.get("customerNameRu"),
        "customer_name_kz": item.get("customerNameKz"),
        "org_bin": item.get("orgBin"),
        "org_pid": item.get("orgPid"),
        "org_name_ru": item.get("orgNameRu"),
        "org_name_kz": item.get("orgNameKz"),
        "ref_buy_status_id": item.get("refBuyStatusId"),
        "start_date": parse_dt(item.get("startDate")),
        "repeat_start_date": parse_dt(item.get("repeatStartDate")),
        "repeat_end_date": parse_dt(item.get("repeatEndDate")),
        "end_date": parse_dt(item.get("endDate")),
        "publish_date": parse_dt(item.get("publishDate")),
        "itogi_date_public": parse_dt(item.get("itogiDatePublic")),
        "ref_type_trade_id": item.get("refTypeTradeId"),
        "disable_person_id": item.get("disablePersonId"),
        "discus_start_date": parse_dt(item.get("discusStartDate")),
        "discus_end_date": parse_dt(item.get("discusEndDate")),
        "id_supplier": item.get("idSupplier"),
        "biin_supplier": item.get("biinSupplier"),
        "parent_id": item.get("parentId"),
        "singl_org_sign": item.get("singlOrgSign"),
        "is_light_industry": item.get("isLightIndustry"),
        "is_construction_work": item.get("isConstructionWork"),
        "ref_spec_purchase_type_id": item.get("refSpecPurchaseTypeId"),
        "last_update_date": parse_dt(item.get("lastUpdateDate")),
        "fin_year": item.get("finYear") or [],
        "kato": item.get("kato") or [],
        "index_date": parse_dt(item.get("indexDate")),
        "system_id": item.get("systemId"),
        "source_hash": payload_hash(item),
        "payload": item,
        "last_refresh_token": refresh_token,
        "last_full_refresh_at": _now() if refresh_token else None,
        "missing_from_source": False,
        "updated_at": _now(),
    }


def _lot_row(item: dict[str, Any], refresh_token: UUID) -> dict[str, Any]:
    return {
        "id": item["id"],
        "trd_buy_id": item["trdBuyId"],
        "lot_number": item.get("lotNumber"),
        "ref_lot_status_id": item.get("refLotStatusId"),
        "last_update_date": parse_dt(item.get("lastUpdateDate")),
        "union_lots": item.get("unionLots"),
        "count": item.get("count"),
        "amount": item.get("amount"),
        "name_ru": item.get("nameRu"),
        "name_kz": item.get("nameKz"),
        "description_ru": item.get("descriptionRu"),
        "description_kz": item.get("descriptionKz"),
        "customer_id": item.get("customerId"),
        "customer_bin": item.get("customerBin"),
        "customer_name_ru": item.get("customerNameRu"),
        "customer_name_kz": item.get("customerNameKz"),
        "trd_buy_number_anno": item.get("trdBuyNumberAnno"),
        "dumping": item.get("dumping"),
        "ref_trade_methods_id": item.get("refTradeMethodsId"),
        "ref_buy_trade_methods_id": item.get("refBuyTradeMethodsId"),
        "psd_sign": item.get("psdSign"),
        "consulting_services": item.get("consultingServices"),
        "point_list": item.get("pointList") or [],
        "enstru_list": item.get("enstruList") or [],
        "pln_point_kato_list": item.get("plnPointKatoList") or [],
        "singl_org_sign": item.get("singlOrgSign"),
        "is_light_industry": item.get("isLightIndustry"),
        "is_construction_work": item.get("isConstructionWork"),
        "disable_person_id": item.get("disablePersonId"),
        "is_deleted": item.get("isDeleted"),
        "system_id": item.get("systemId"),
        "index_date": parse_dt(item.get("indexDate")),
        "source_hash": payload_hash(item),
        "payload": item,
        "last_refresh_token": refresh_token,
        "missing_from_source": False,
        "updated_at": _now(),
    }


def _plan_row(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": item["id"],
        "rootrecord_id": item.get("rootrecordId"),
        "sys_subjects_id": item.get("sysSubjectsId"),
        "sys_organizator_id": item.get("sysOrganizatorId"),
        "subject_biin": item.get("subjectBiin"),
        "subject_name_ru": item.get("subjectNameRu"),
        "subject_name_kz": item.get("subjectNameKz"),
        "name_ru": item.get("nameRu"),
        "name_kz": item.get("nameKz"),
        "count": item.get("count"),
        "price": item.get("price"),
        "amount": item.get("amount"),
        "ref_units_code": item.get("refUnitsCode"),
        "ref_trade_methods_id": item.get("refTradeMethodsId"),
        "ref_subject_type_id": item.get("refSubjectTypeId"),
        "ref_enstru_code": item.get("refEnstruCode"),
        "ref_finsource_id": item.get("refFinsourceId"),
        "ref_abp_code": item.get("refAbpCode"),
        "is_qvazi": item.get("isQvazi"),
        "date_create": parse_dt(item.get("dateCreate")),
        "ts": parse_dt(item.get("timestamp")),
        "is_active": item.get("isActive"),
        "active_act_id": item.get("activeActId"),
        "is_deleted": item.get("isDeleted"),
        "system_id": item.get("systemId"),
        "index_date": parse_dt(item.get("indexDate")),
        "source_hash": payload_hash(item),
        "payload": item,
        "updated_at": _now(),
    }


def _app_row(item: dict[str, Any], refresh_token: UUID) -> dict[str, Any]:
    return {
        "id": item["id"],
        "buy_id": item["buyId"],
        "supplier_id": item.get("supplierId"),
        "cr_fio": item.get("crFio"),
        "mod_fio": item.get("modFio"),
        "supplier_bin_iin": item.get("supplierBinIin"),
        "prot_id": item.get("protId"),
        "prot_number": item.get("protNumber"),
        "date_apply": parse_dt(item.get("dateApply")),
        "is_deleted": item.get("isDeleted"),
        "system_id": item.get("systemId"),
        "index_date": parse_dt(item.get("indexDate")),
        "source_hash": payload_hash(item),
        "payload": item,
        "last_refresh_token": refresh_token,
        "missing_from_source": False,
        "updated_at": _now(),
    }


def _app_lot_row(item: dict[str, Any], refresh_token: UUID) -> dict[str, Any]:
    return {
        "id": item["id"],
        "app_id": item["appId"],
        "lot_id": item.get("lotId"),
        "point_list": item.get("pointList") or [],
        "status_id": item.get("statusId"),
        "price": item.get("price"),
        "amount": item.get("amount"),
        "discount_value": item.get("discountValue"),
        "discount_price": item.get("discountPrice"),
        "is_deleted": item.get("isDeleted"),
        "system_id": item.get("systemId"),
        "index_date": parse_dt(item.get("indexDate")),
        "source_hash": payload_hash(item),
        "payload": item,
        "last_refresh_token": refresh_token,
        "missing_from_source": False,
        "updated_at": _now(),
    }


def _file_buy_row(trd_buy_id: int, item: dict[str, Any], refresh_token: UUID) -> dict[str, Any]:
    return {
        "trd_buy_id": trd_buy_id,
        "source_file_id": item["id"],
        "object_ids": item.get("objectId") or [],
        "file_path": item.get("filePath"),
        "original_name": item.get("originalName"),
        "name_ru": item.get("nameRu"),
        "name_kz": item.get("nameKz"),
        "index_date": parse_dt(item.get("indexDate")),
        "system_id": item.get("systemId"),
        "minio_path": None,
        "source_hash": payload_hash(item),
        "payload": item,
        "last_refresh_token": refresh_token,
        "missing_from_source": False,
        "updated_at": _now(),
    }


def _file_lot_row(lot_id: int, item: dict[str, Any], refresh_token: UUID) -> dict[str, Any]:
    return {
        "lot_id": lot_id,
        "source_file_id": item["id"],
        "object_id": item.get("objectId"),
        "file_path": item.get("filePath"),
        "original_name": item.get("originalName"),
        "name_ru": item.get("nameRu"),
        "name_kz": item.get("nameKz"),
        "index_date": parse_dt(item.get("indexDate")),
        "system_id": item.get("systemId"),
        "minio_path": None,
        "source_hash": payload_hash(item),
        "payload": item,
        "last_refresh_token": refresh_token,
        "missing_from_source": False,
        "updated_at": _now(),
    }


async def _bulk_upsert(
    session: AsyncSession,
    model: Any,
    rows: list[dict[str, Any]],
    conflict_cols: Sequence[Any],
    exclude: set[str] | None = None,
) -> int:
    table_name = model.__table__.name

    if not rows:
        return 0

    exclude = exclude or set()
    conflict_names = [col.name if hasattr(col, "name") else str(col) for col in conflict_cols]
    conflict_names_set = set(conflict_names)

    # Deduplicate rows based on conflict columns. Keep the last occurrence.
    # Note: We sort FIRST to ensure deterministic order (prevention of deadlocks),
    # then deduplicate while maintaining that order.
    
    # Sort helper to handle potential None values in keys
    def sort_key(row):
        return tuple((row.get(k) is None, row.get(k)) for k in conflict_names)

    # Sort all rows first for deterministic locking order
    rows.sort(key=sort_key)

    seen = set()
    deduped_rows = []
    # Since they are sorted, we can just take the last one for each key to deduplicate
    # and maintain the sorted order.
    for row in reversed(rows):
        key = tuple(row.get(k) for k in conflict_names)
        if key not in seen:
            seen.add(key)
            deduped_rows.append(row)
    
    # Reverse back to maintain the original sorted order (ascending)
    deduped_rows.reverse()

    logger.info("Upsert start | table=%s | incoming_rows=%s | deduped_rows=%s", table_name, len(rows), len(deduped_rows))

    # Calculate chunk size to stay under PostgreSQL limit (32767 arguments)
    num_cols = len(model.__table__.columns)
    # Use a safe limit for parameters per execute call
    chunk_size = max(1, 30000 // num_cols)
    
    total_upserted = 0
    for i in range(0, len(deduped_rows), chunk_size):
        chunk = deduped_rows[i : i + chunk_size]
        stmt = pg_insert(model).values(chunk)
        update_cols = {
            col.name: getattr(stmt.excluded, col.name)
            for col in model.__table__.columns
            if col.name not in conflict_names_set and col.name not in exclude
        }
        stmt = stmt.on_conflict_do_update(index_elements=conflict_cols, set_=update_cols)
        await session.execute(stmt)
        total_upserted += len(chunk)

    logger.info("Upsert done | table=%s | rows=%s", table_name, total_upserted)
    return total_upserted


async def _load_existing_ids(session: AsyncSession, model: Any, ids: list[int]) -> set[int]:
    if not ids:
        return set()
    result = await session.execute(select(model.id).where(model.id.in_(ids)))
    return set(int(x) for x in result.scalars().all())


async def upsert_subjects(session: AsyncSession, items: list[dict[str, Any]]) -> None:
    rows = [_subject_row(item) for item in items if item and item.get("pid") is not None]
    await _bulk_upsert(session, Subject, rows, [Subject.pid])


async def upsert_trd_buys(
    session: AsyncSession,
    items: list[dict[str, Any]],
    refresh_token: UUID | None = None,
) -> None:
    rows = [_buy_row(item, refresh_token=refresh_token) for item in items if item.get("id") is not None]
    exclude: set[str] = set()
    if refresh_token is None:
        exclude |= {"last_refresh_token", "last_full_refresh_at"}
    await _bulk_upsert(session, TrdBuy, rows, [TrdBuy.id], exclude=exclude)


async def upsert_plans(session: AsyncSession, items: list[dict[str, Any]]) -> None:
    rows = [_plan_row(item) for item in items if item.get("id") is not None]
    await _bulk_upsert(session, PlnPoint, rows, [PlnPoint.id])


async def replace_lots_batch(
    session: AsyncSession,
    buy_ids: list[int],
    items: list[dict[str, Any]],
    refresh_token: UUID,
) -> None:
    logger.info(
        "Replace start batch | entity=lots | buy_ids_count=%s | incoming_rows=%s | refresh_token=%s",
        len(buy_ids),
        len(items),
        refresh_token,
    )

    rows = [_lot_row(item, refresh_token) for item in items if item.get("id") is not None]
    await _bulk_upsert(session, Lot, rows, [Lot.id])

    result = await session.execute(
        update(Lot)
        .where(
            Lot.trd_buy_id.in_(buy_ids),
            Lot.last_refresh_token.is_distinct_from(refresh_token),
        )
        .values(missing_from_source=True, updated_at=_now())
    )

    logger.info(
        "Replace done batch | entity=lots | buy_ids_count=%s | upserted=%s | marked_missing=%s",
        len(buy_ids),
        len(rows),
        result.rowcount or 0,
    )


async def replace_buy_files_batch(
    session: AsyncSession,
    buy_ids: list[int],
    items: list[dict[str, Any]],
    refresh_token: UUID,
) -> None:
    # This expects a list of file items already including buy_id information
    # but based on the hydrator, we have raw buys.
    # So we'll use replace_buy_files_batch_from_buys instead.
    pass


async def replace_buy_files_batch_from_buys(
    session: AsyncSession,
    buy_ids: list[int],
    buy_items: list[dict[str, Any]],
    refresh_token: UUID,
) -> None:
    all_file_rows = []
    for buy in buy_items:
        buy_id = buy.get("id")
        if buy_id is None:
            continue
        files = buy.get("Files") or []
        all_file_rows.extend([_file_buy_row(buy_id, f, refresh_token) for f in files if f.get("id") is not None])

    logger.info(
        "Replace start batch | entity=file_trd_buy | buy_ids_count=%s | incoming_rows=%s | refresh_token=%s",
        len(buy_ids),
        len(all_file_rows),
        refresh_token,
    )

    await _bulk_upsert(
        session,
        FileTrdBuy,
        all_file_rows,
        [FileTrdBuy.trd_buy_id, FileTrdBuy.source_file_id],
        exclude={"minio_path"},
    )

    result = await session.execute(
        update(FileTrdBuy)
        .where(
            FileTrdBuy.trd_buy_id.in_(buy_ids),
            FileTrdBuy.last_refresh_token.is_distinct_from(refresh_token),
        )
        .values(missing_from_source=True, updated_at=_now())
    )

    logger.info(
        "Replace done batch | entity=file_trd_buy | buy_ids_count=%s | upserted=%s | marked_missing=%s",
        len(buy_ids),
        len(all_file_rows),
        result.rowcount or 0,
    )


async def replace_lot_files_batch_from_lots(
    session: AsyncSession,
    lot_ids: list[int],
    lot_items: list[dict[str, Any]],
    refresh_token: UUID,
) -> None:
    all_file_rows = []
    for lot in lot_items:
        lot_id = lot.get("id")
        if lot_id is None:
            continue
        files = lot.get("Files") or []
        all_file_rows.extend([_file_lot_row(lot_id, f, refresh_token) for f in files if f.get("id") is not None])

    logger.info(
        "Replace start batch | entity=file_lots | lot_ids_count=%s | incoming_rows=%s | refresh_token=%s",
        len(lot_ids),
        len(all_file_rows),
        refresh_token,
    )

    await _bulk_upsert(
        session,
        FileLot,
        all_file_rows,
        [FileLot.lot_id, FileLot.source_file_id],
        exclude={"minio_path"},
    )

    if lot_ids:
        result = await session.execute(
            update(FileLot)
            .where(
                FileLot.lot_id.in_(lot_ids),
                FileLot.last_refresh_token.is_distinct_from(refresh_token),
            )
            .values(missing_from_source=True, updated_at=_now())
        )
        marked_missing = result.rowcount or 0
    else:
        marked_missing = 0

    logger.info(
        "Replace done batch | entity=file_lots | lot_ids_count=%s | upserted=%s | marked_missing=%s",
        len(lot_ids),
        len(all_file_rows),
        marked_missing,
    )


async def replace_apps_batch(
    session: AsyncSession,
    buy_ids: list[int],
    items: list[dict[str, Any]],
    refresh_token: UUID,
) -> list[dict[str, Any]]:
    logger.info(
        "Replace start batch | entity=trd_apps_bundle | buy_ids_count=%s | incoming_apps=%s | refresh_token=%s",
        len(buy_ids),
        len(items),
        refresh_token,
    )

    app_rows = [_app_row(item, refresh_token) for item in items if item.get("id") is not None]
    await _bulk_upsert(session, TrdApp, app_rows, [TrdApp.id])

    app_lots = [app_lot for app in items for app_lot in (app.get("AppLots") or [])]
    app_lot_rows = [_app_lot_row(item, refresh_token) for item in app_lots if item.get("id") is not None]

    requested_lot_ids = {row["lot_id"] for row in app_lot_rows if row.get("lot_id") is not None}
    existing_lot_ids = await _load_existing_ids(session, Lot, list(requested_lot_ids))

    valid_app_lot_rows = [
        row for row in app_lot_rows 
        if row.get("lot_id") is None or row["lot_id"] in existing_lot_ids
    ]
    skipped_app_lots = len(app_lot_rows) - len(valid_app_lot_rows)
    if skipped_app_lots:
        logger.warning(
            "Skipping %s app_lots because referenced lot_id is missing | batch_size=%s",
            skipped_app_lots,
            len(buy_ids),
        )

    await _bulk_upsert(session, TrdAppLot, valid_app_lot_rows, [TrdAppLot.id])

    app_result = await session.execute(
        update(TrdApp)
        .where(
            TrdApp.buy_id.in_(buy_ids),
            TrdApp.last_refresh_token.is_distinct_from(refresh_token),
        )
        .values(missing_from_source=True, updated_at=_now())
    )

    app_id_subquery = select(TrdApp.id).where(TrdApp.buy_id.in_(buy_ids))
    app_lot_result = await session.execute(
        update(TrdAppLot)
        .where(
            TrdAppLot.app_id.in_(app_id_subquery),
            TrdAppLot.last_refresh_token.is_distinct_from(refresh_token),
        )
        .values(missing_from_source=True, updated_at=_now())
    )

    logger.info(
        "Replace done batch | entity=trd_apps_bundle | buy_ids_count=%s | upserted_apps=%s | upserted_app_lots=%s | marked_missing_apps=%s | marked_missing_app_lots=%s",
        len(buy_ids),
        len(app_rows),
        len(valid_app_lot_rows),
        app_result.rowcount or 0,
        app_lot_result.rowcount or 0,
    )
    return app_lots


async def replace_lot_plan_links(
    session: AsyncSession,
    lot_items: list[dict[str, Any]],
    refresh_token: UUID,
) -> None:
    raw_rows: list[dict[str, Any]] = []
    requested_lot_ids: set[int] = set()
    requested_plan_ids: set[int] = set()

    for lot in lot_items:
        lot_id = lot.get("id")
        if lot_id is None:
            continue

        requested_lot_ids.add(int(lot_id))

        for plan_id in lot.get("pointList") or []:
            if plan_id is None:
                continue
            requested_plan_ids.add(int(plan_id))
            raw_rows.append(
                {
                    "lot_id": int(lot_id),
                    "plan_id": int(plan_id),
                    "last_refresh_token": refresh_token,
                    "missing_from_source": False,
                    "updated_at": _now(),
                }
            )

    existing_lot_ids = await _load_existing_ids(session, Lot, list(requested_lot_ids))
    existing_plan_ids = await _load_existing_ids(session, PlnPoint, list(requested_plan_ids))

    rows = [
        row
        for row in raw_rows
        if row["lot_id"] in existing_lot_ids and row["plan_id"] in existing_plan_ids
    ]
    skipped = len(raw_rows) - len(rows)

    logger.info(
        "Replace start | entity=lot_plan_links | raw_links=%s | valid_links=%s | skipped=%s | refresh_token=%s",
        len(raw_rows),
        len(rows),
        skipped,
        refresh_token,
    )

    await _bulk_upsert(session, LotPlanLink, rows, [LotPlanLink.lot_id, LotPlanLink.plan_id])

    marked_missing = 0
    if requested_lot_ids:
        result = await session.execute(
            update(LotPlanLink)
            .where(
                LotPlanLink.lot_id.in_(list(requested_lot_ids)),
                LotPlanLink.last_refresh_token.is_distinct_from(refresh_token),
            )
            .values(missing_from_source=True, updated_at=_now())
        )
        marked_missing = result.rowcount or 0

    logger.info(
        "Replace done | entity=lot_plan_links | upserted=%s | marked_missing=%s | skipped=%s",
        len(rows),
        marked_missing,
        skipped,
    )


async def replace_app_lot_plan_links(
    session: AsyncSession,
    app_lot_items: list[dict[str, Any]],
    refresh_token: UUID,
) -> None:
    raw_rows: list[dict[str, Any]] = []
    requested_app_lot_ids: set[int] = set()
    requested_plan_ids: set[int] = set()

    for app_lot in app_lot_items:
        app_lot_id = app_lot.get("id")
        if app_lot_id is None:
            continue

        requested_app_lot_ids.add(int(app_lot_id))

        for plan_id in app_lot.get("pointList") or []:
            if plan_id is None:
                continue
            requested_plan_ids.add(int(plan_id))
            raw_rows.append(
                {
                    "app_lot_id": int(app_lot_id),
                    "plan_id": int(plan_id),
                    "last_refresh_token": refresh_token,
                    "missing_from_source": False,
                    "updated_at": _now(),
                }
            )

    existing_app_lot_ids = await _load_existing_ids(session, TrdAppLot, list(requested_app_lot_ids))
    existing_plan_ids = await _load_existing_ids(session, PlnPoint, list(requested_plan_ids))

    rows = [
        row
        for row in raw_rows
        if row["app_lot_id"] in existing_app_lot_ids and row["plan_id"] in existing_plan_ids
    ]
    skipped = len(raw_rows) - len(rows)

    logger.info(
        "Replace start | entity=app_lot_plan_links | raw_links=%s | valid_links=%s | skipped=%s | refresh_token=%s",
        len(raw_rows),
        len(rows),
        skipped,
        refresh_token,
    )

    await _bulk_upsert(session, AppLotPlanLink, rows, [AppLotPlanLink.app_lot_id, AppLotPlanLink.plan_id])

    marked_missing = 0
    if requested_app_lot_ids:
        result = await session.execute(
            update(AppLotPlanLink)
            .where(
                AppLotPlanLink.app_lot_id.in_(list(requested_app_lot_ids)),
                AppLotPlanLink.last_refresh_token.is_distinct_from(refresh_token),
            )
            .values(missing_from_source=True, updated_at=_now())
        )
        marked_missing = result.rowcount or 0

    logger.info(
        "Replace done | entity=app_lot_plan_links | upserted=%s | marked_missing=%s | skipped=%s",
        len(rows),
        marked_missing,
        skipped,
    )