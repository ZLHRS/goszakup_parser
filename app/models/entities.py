from __future__ import annotations

from datetime import datetime
from uuid import UUID

from sqlalchemy import JSON, BigInteger, Boolean, DateTime, ForeignKey, Index, Integer, Numeric, String, Text, UniqueConstraint, func
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class SyncState(Base):
    __tablename__ = "sync_state"

    stage: Mapped[str] = mapped_column(Text, primary_key=True)
    cursor: Mapped[dict] = mapped_column(JSONB, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class BuyRefreshQueue(Base):
    __tablename__ = "buy_refresh_queue"

    buy_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=100)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_retry_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False, default="pending")
    last_error: Mapped[str | None] = mapped_column(Text)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class Subject(Base):
    __tablename__ = "subjects"

    pid: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    bin: Mapped[str | None] = mapped_column(String)
    iin: Mapped[str | None] = mapped_column(String)
    inn: Mapped[str | None] = mapped_column(String)
    unp: Mapped[str | None] = mapped_column(String)
    name: Mapped[str | None] = mapped_column(Text)
    name_ru: Mapped[str | None] = mapped_column(Text)
    name_kz: Mapped[str | None] = mapped_column(Text)
    full_name: Mapped[str | None] = mapped_column(Text)
    full_name_ru: Mapped[str | None] = mapped_column(Text)
    full_name_kz: Mapped[str | None] = mapped_column(Text)
    email: Mapped[str | None] = mapped_column(Text)
    phone: Mapped[str | None] = mapped_column(Text)
    website: Mapped[str | None] = mapped_column(Text)
    country_code: Mapped[str | None] = mapped_column(String)
    kato_list: Mapped[list[str]] = mapped_column(ARRAY(Text), default=list, nullable=False)
    qvazi: Mapped[int | None] = mapped_column(Integer)
    customer: Mapped[int | None] = mapped_column(Integer)
    organizer: Mapped[int | None] = mapped_column(Integer)
    supplier: Mapped[int | None] = mapped_column(Integer)
    type_supplier: Mapped[int | None] = mapped_column(Integer)
    krp_code: Mapped[int | None] = mapped_column(Integer)
    year: Mapped[int | None] = mapped_column(Integer)
    mark_resident: Mapped[int | None] = mapped_column(Integer)
    last_update_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    index_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    system_id: Mapped[int | None] = mapped_column(BigInteger)
    source_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSONB)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class TrdBuy(Base):
    __tablename__ = "trd_buys"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    number_anno: Mapped[str | None] = mapped_column(Text)
    name_ru: Mapped[str | None] = mapped_column(Text)
    name_kz: Mapped[str | None] = mapped_column(Text)
    total_sum: Mapped[float | None] = mapped_column(Numeric(18, 2))
    count_lots: Mapped[int | None] = mapped_column(Integer)
    ref_trade_methods_id: Mapped[int | None] = mapped_column(Integer)
    ref_subject_type_id: Mapped[int | None] = mapped_column(Integer)
    customer_bin: Mapped[str | None] = mapped_column(String)
    customer_pid: Mapped[int | None] = mapped_column(BigInteger)
    customer_name_ru: Mapped[str | None] = mapped_column(Text)
    customer_name_kz: Mapped[str | None] = mapped_column(Text)
    org_bin: Mapped[str | None] = mapped_column(String)
    org_pid: Mapped[int | None] = mapped_column(BigInteger)
    org_name_ru: Mapped[str | None] = mapped_column(Text)
    org_name_kz: Mapped[str | None] = mapped_column(Text)
    ref_buy_status_id: Mapped[int | None] = mapped_column(Integer)
    start_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    repeat_start_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    repeat_end_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    end_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    publish_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    itogi_date_public: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ref_type_trade_id: Mapped[int | None] = mapped_column(Integer)
    disable_person_id: Mapped[int | None] = mapped_column(Integer)
    discus_start_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    discus_end_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    id_supplier: Mapped[int | None] = mapped_column(BigInteger)
    biin_supplier: Mapped[str | None] = mapped_column(String)
    parent_id: Mapped[int | None] = mapped_column(BigInteger)
    singl_org_sign: Mapped[int | None] = mapped_column(Integer)
    is_light_industry: Mapped[int | None] = mapped_column(Integer)
    is_construction_work: Mapped[int | None] = mapped_column(Integer)
    ref_spec_purchase_type_id: Mapped[int | None] = mapped_column(Integer)
    last_update_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    fin_year: Mapped[list[int]] = mapped_column(ARRAY(Integer), default=list, nullable=False)
    kato: Mapped[list[str]] = mapped_column(ARRAY(Text), default=list, nullable=False)
    index_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    system_id: Mapped[int | None] = mapped_column(BigInteger)
    source_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSONB)
    last_refresh_token: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True))
    last_full_refresh_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    missing_from_source: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class Lot(Base):
    __tablename__ = "lots"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    trd_buy_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("trd_buys.id"), nullable=False)
    lot_number: Mapped[str | None] = mapped_column(Text)
    ref_lot_status_id: Mapped[int | None] = mapped_column(Integer)
    last_update_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    union_lots: Mapped[int | None] = mapped_column(Integer)
    count: Mapped[float | None] = mapped_column(Numeric(18, 4))
    amount: Mapped[float | None] = mapped_column(Numeric(18, 2))
    name_ru: Mapped[str | None] = mapped_column(Text)
    name_kz: Mapped[str | None] = mapped_column(Text)
    description_ru: Mapped[str | None] = mapped_column(Text)
    description_kz: Mapped[str | None] = mapped_column(Text)
    customer_id: Mapped[int | None] = mapped_column(BigInteger)
    customer_bin: Mapped[str | None] = mapped_column(String)
    customer_name_ru: Mapped[str | None] = mapped_column(Text)
    customer_name_kz: Mapped[str | None] = mapped_column(Text)
    trd_buy_number_anno: Mapped[str | None] = mapped_column(Text)
    dumping: Mapped[int | None] = mapped_column(Integer)
    ref_trade_methods_id: Mapped[int | None] = mapped_column(Integer)
    ref_buy_trade_methods_id: Mapped[int | None] = mapped_column(Integer)
    psd_sign: Mapped[int | None] = mapped_column(Integer)
    consulting_services: Mapped[int | None] = mapped_column(Integer)
    point_list: Mapped[list[int]] = mapped_column(ARRAY(BigInteger), default=list, nullable=False)
    enstru_list: Mapped[list[int]] = mapped_column(ARRAY(BigInteger), default=list, nullable=False)
    pln_point_kato_list: Mapped[list[str]] = mapped_column(ARRAY(Text), default=list, nullable=False)
    singl_org_sign: Mapped[int | None] = mapped_column(Integer)
    is_light_industry: Mapped[int | None] = mapped_column(Integer)
    is_construction_work: Mapped[int | None] = mapped_column(Integer)
    disable_person_id: Mapped[int | None] = mapped_column(Integer)
    is_deleted: Mapped[int | None] = mapped_column(Integer)
    system_id: Mapped[int | None] = mapped_column(BigInteger)
    index_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSONB)
    last_refresh_token: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True))
    missing_from_source: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class PlnPoint(Base):
    __tablename__ = "pln_points"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    rootrecord_id: Mapped[int | None] = mapped_column(BigInteger)
    sys_subjects_id: Mapped[int | None] = mapped_column(BigInteger)
    sys_organizator_id: Mapped[int | None] = mapped_column(BigInteger)
    subject_biin: Mapped[str | None] = mapped_column(String)
    subject_name_ru: Mapped[str | None] = mapped_column(Text)
    subject_name_kz: Mapped[str | None] = mapped_column(Text)
    name_ru: Mapped[str | None] = mapped_column(Text)
    name_kz: Mapped[str | None] = mapped_column(Text)
    count: Mapped[float | None] = mapped_column(Numeric(18, 4))
    price: Mapped[float | None] = mapped_column(Numeric(18, 4))
    amount: Mapped[float | None] = mapped_column(Numeric(18, 2))
    ref_units_code: Mapped[str | None] = mapped_column(String)
    ref_trade_methods_id: Mapped[int | None] = mapped_column(Integer)
    ref_subject_type_id: Mapped[int | None] = mapped_column(Integer)
    ref_enstru_code: Mapped[str | None] = mapped_column(String)
    ref_finsource_id: Mapped[int | None] = mapped_column(Integer)
    ref_abp_code: Mapped[int | None] = mapped_column(Integer)
    is_qvazi: Mapped[int | None] = mapped_column(Integer)
    date_create: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ts: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    is_active: Mapped[int | None] = mapped_column(Integer)
    active_act_id: Mapped[int | None] = mapped_column(BigInteger)
    is_deleted: Mapped[int | None] = mapped_column(Integer)
    system_id: Mapped[int | None] = mapped_column(BigInteger)
    index_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSONB)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class LotPlanLink(Base):
    __tablename__ = "lot_plan_links"

    lot_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lots.id"), primary_key=True)
    plan_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("pln_points.id"), primary_key=True)
    last_refresh_token: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True))
    missing_from_source: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class TrdApp(Base):
    __tablename__ = "trd_apps"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    buy_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("trd_buys.id"), nullable=False)
    supplier_id: Mapped[int | None] = mapped_column(BigInteger)
    cr_fio: Mapped[str | None] = mapped_column(Text)
    mod_fio: Mapped[str | None] = mapped_column(Text)
    supplier_bin_iin: Mapped[str | None] = mapped_column(String)
    prot_id: Mapped[int | None] = mapped_column(BigInteger)
    prot_number: Mapped[str | None] = mapped_column(Text)
    date_apply: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    is_deleted: Mapped[int | None] = mapped_column(Integer)
    system_id: Mapped[int | None] = mapped_column(BigInteger)
    index_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSONB)
    last_refresh_token: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True))
    missing_from_source: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class TrdAppLot(Base):
    __tablename__ = "trd_app_lots"
    __table_args__ = (Index("ix_trd_app_lots_app_id", "app_id"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    app_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("trd_apps.id"), nullable=False)
    lot_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("lots.id"))
    point_list: Mapped[list[int]] = mapped_column(ARRAY(BigInteger), default=list, nullable=False)
    status_id: Mapped[int | None] = mapped_column(Integer)
    price: Mapped[float | None] = mapped_column(Numeric(18, 4))
    amount: Mapped[float | None] = mapped_column(Numeric(18, 2))
    discount_value: Mapped[float | None] = mapped_column(Numeric(18, 4))
    discount_price: Mapped[float | None] = mapped_column(Numeric(18, 4))
    is_deleted: Mapped[int | None] = mapped_column(Integer)
    system_id: Mapped[int | None] = mapped_column(BigInteger)
    index_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSONB)
    last_refresh_token: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True))
    missing_from_source: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class AppLotPlanLink(Base):
    __tablename__ = "app_lot_plan_links"

    app_lot_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("trd_app_lots.id"), primary_key=True)
    plan_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("pln_points.id"), primary_key=True)
    last_refresh_token: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True))
    missing_from_source: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class FileTrdBuy(Base):
    __tablename__ = "file_trd_buy"
    __table_args__ = (UniqueConstraint("trd_buy_id", "source_file_id", name="uq_file_trd_buy"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    trd_buy_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("trd_buys.id"), nullable=False)
    source_file_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    object_ids: Mapped[list[int]] = mapped_column(ARRAY(BigInteger), default=list, nullable=False)
    file_path: Mapped[str | None] = mapped_column(Text)
    original_name: Mapped[str | None] = mapped_column(Text)
    name_ru: Mapped[str | None] = mapped_column(Text)
    name_kz: Mapped[str | None] = mapped_column(Text)
    index_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    system_id: Mapped[int | None] = mapped_column(BigInteger)
    minio_path: Mapped[str | None] = mapped_column(Text)
    source_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSONB)
    last_refresh_token: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True))
    missing_from_source: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class FileLot(Base):
    __tablename__ = "file_lots"
    __table_args__ = (UniqueConstraint("lot_id", "source_file_id", name="uq_file_lots"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    lot_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lots.id"), nullable=False)
    source_file_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    object_id: Mapped[int | None] = mapped_column(BigInteger)
    file_path: Mapped[str | None] = mapped_column(Text)
    original_name: Mapped[str | None] = mapped_column(Text)
    name_ru: Mapped[str | None] = mapped_column(Text)
    name_kz: Mapped[str | None] = mapped_column(Text)
    index_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    system_id: Mapped[int | None] = mapped_column(BigInteger)
    minio_path: Mapped[str | None] = mapped_column(Text)
    source_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSONB)
    last_refresh_token: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True))
    missing_from_source: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
