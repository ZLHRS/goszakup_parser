create extension if not exists "uuid-ossp";

create table if not exists sync_state (
    stage text primary key,
    cursor jsonb not null,
    updated_at timestamptz not null default now()
);

create table if not exists buy_refresh_queue (
    buy_id bigint primary key,
    reason text not null,
    priority int not null default 100,
    attempts int not null default 0,
    next_retry_at timestamptz not null default now(),
    status text not null default 'pending',
    last_error text null,
    updated_at timestamptz not null default now()
);

create table if not exists subjects (
    pid bigint primary key,
    bin text null,
    iin text null,
    inn text null,
    unp text null,
    name text null,
    name_ru text null,
    name_kz text null,
    full_name text null,
    full_name_ru text null,
    full_name_kz text null,
    email text null,
    phone text null,
    website text null,
    country_code text null,
    kato_list text[] not null default '{}',
    qvazi int null,
    customer int null,
    organizer int null,
    supplier int null,
    type_supplier int null,
    krp_code int null,
    year int null,
    mark_resident int null,
    last_update_date timestamptz null,
    index_date timestamptz null,
    system_id bigint null,
    source_hash text not null,
    payload jsonb null,
    updated_at timestamptz not null default now()
);

create table if not exists trd_buys (
    id bigint primary key,
    number_anno text null,
    name_ru text null,
    name_kz text null,
    total_sum numeric(18,2) null,
    count_lots int null,
    ref_trade_methods_id int null,
    ref_subject_type_id int null,
    customer_bin text null,
    customer_pid bigint null,
    customer_name_ru text null,
    customer_name_kz text null,
    org_bin text null,
    org_pid bigint null,
    org_name_ru text null,
    org_name_kz text null,
    ref_buy_status_id int null,
    start_date timestamptz null,
    repeat_start_date timestamptz null,
    repeat_end_date timestamptz null,
    end_date timestamptz null,
    publish_date timestamptz null,
    itogi_date_public timestamptz null,
    ref_type_trade_id int null,
    disable_person_id int null,
    discus_start_date timestamptz null,
    discus_end_date timestamptz null,
    id_supplier bigint null,
    biin_supplier text null,
    parent_id bigint null,
    singl_org_sign int null,
    is_light_industry int null,
    is_construction_work int null,
    ref_spec_purchase_type_id int null,
    last_update_date timestamptz null,
    fin_year int[] not null default '{}',
    kato text[] not null default '{}',
    index_date timestamptz null,
    system_id bigint null,
    source_hash text not null,
    payload jsonb null,
    last_refresh_token uuid null,
    last_full_refresh_at timestamptz null,
    missing_from_source boolean not null default false,
    updated_at timestamptz not null default now()
);

create table if not exists lots (
    id bigint primary key,
    trd_buy_id bigint not null references trd_buys(id),
    lot_number text null,
    ref_lot_status_id int null,
    last_update_date timestamptz null,
    union_lots int null,
    count numeric(18,4) null,
    amount numeric(18,2) null,
    name_ru text null,
    name_kz text null,
    description_ru text null,
    description_kz text null,
    customer_id bigint null,
    customer_bin text null,
    customer_name_ru text null,
    customer_name_kz text null,
    trd_buy_number_anno text null,
    dumping int null,
    ref_trade_methods_id int null,
    ref_buy_trade_methods_id int null,
    psd_sign int null,
    consulting_services int null,
    point_list bigint[] not null default '{}',
    enstru_list bigint[] not null default '{}',
    pln_point_kato_list text[] not null default '{}',
    singl_org_sign int null,
    is_light_industry int null,
    is_construction_work int null,
    disable_person_id int null,
    is_deleted int null,
    system_id bigint null,
    index_date timestamptz null,
    source_hash text not null,
    payload jsonb null,
    last_refresh_token uuid null,
    missing_from_source boolean not null default false,
    updated_at timestamptz not null default now()
);

create table if not exists pln_points (
    id bigint primary key,
    rootrecord_id bigint null,
    sys_subjects_id bigint null,
    sys_organizator_id bigint null,
    subject_biin text null,
    subject_name_ru text null,
    subject_name_kz text null,
    name_ru text null,
    name_kz text null,
    count numeric(18,4) null,
    price numeric(18,4) null,
    amount numeric(18,2) null,
    ref_units_code text null,
    ref_trade_methods_id int null,
    ref_subject_type_id int null,
    ref_enstru_code text null,
    ref_finsource_id int null,
    ref_abp_code int null,
    is_qvazi int null,
    date_create timestamptz null,
    ts timestamptz null,
    is_active int null,
    active_act_id bigint null,
    is_deleted int null,
    system_id bigint null,
    index_date timestamptz null,
    source_hash text not null,
    payload jsonb null,
    updated_at timestamptz not null default now()
);

create table if not exists lot_plan_links (
    lot_id bigint not null references lots(id),
    plan_id bigint not null references pln_points(id),
    last_refresh_token uuid null,
    missing_from_source boolean not null default false,
    updated_at timestamptz not null default now(),
    primary key (lot_id, plan_id)
);

create table if not exists trd_apps (
    id bigint primary key,
    buy_id bigint not null references trd_buys(id),
    supplier_id bigint null,
    cr_fio text null,
    mod_fio text null,
    supplier_bin_iin text null,
    prot_id bigint null,
    prot_number text null,
    date_apply timestamptz null,
    is_deleted int null,
    system_id bigint null,
    index_date timestamptz null,
    source_hash text not null,
    payload jsonb null,
    last_refresh_token uuid null,
    missing_from_source boolean not null default false,
    updated_at timestamptz not null default now()
);

create table if not exists trd_app_lots (
    id bigint primary key,
    app_id bigint not null references trd_apps(id),
    lot_id bigint null references lots(id),
    point_list bigint[] not null default '{}',
    status_id int null,
    price numeric(18,4) null,
    amount numeric(18,2) null,
    discount_value numeric(18,4) null,
    discount_price numeric(18,4) null,
    is_deleted int null,
    system_id bigint null,
    index_date timestamptz null,
    source_hash text not null,
    payload jsonb null,
    last_refresh_token uuid null,
    missing_from_source boolean not null default false,
    updated_at timestamptz not null default now()
);

create table if not exists app_lot_plan_links (
    app_lot_id bigint not null references trd_app_lots(id),
    plan_id bigint not null references pln_points(id),
    last_refresh_token uuid null,
    missing_from_source boolean not null default false,
    updated_at timestamptz not null default now(),
    primary key (app_lot_id, plan_id)
);

create table if not exists file_trd_buy (
    id bigserial primary key,
    trd_buy_id bigint not null references trd_buys(id),
    source_file_id bigint not null,
    object_ids bigint[] not null default '{}',
    file_path text null,
    original_name text null,
    name_ru text null,
    name_kz text null,
    index_date timestamptz null,
    system_id bigint null,
    minio_path text null,
    source_hash text not null,
    payload jsonb null,
    last_refresh_token uuid null,
    missing_from_source boolean not null default false,
    updated_at timestamptz not null default now(),
    unique (trd_buy_id, source_file_id)
);

create table if not exists file_lots (
    id bigserial primary key,
    lot_id bigint not null references lots(id),
    source_file_id bigint not null,
    object_id bigint null,
    file_path text null,
    original_name text null,
    name_ru text null,
    name_kz text null,
    index_date timestamptz null,
    system_id bigint null,
    minio_path text null,
    source_hash text not null,
    payload jsonb null,
    last_refresh_token uuid null,
    missing_from_source boolean not null default false,
    updated_at timestamptz not null default now(),
    unique (lot_id, source_file_id)
);

create index if not exists ix_trd_buys_publish_date on trd_buys(publish_date);
create index if not exists ix_trd_buys_last_update_date on trd_buys(last_update_date);
create index if not exists ix_lots_trd_buy_id on lots(trd_buy_id);
create index if not exists ix_lots_last_update_date on lots(last_update_date);
create index if not exists ix_pln_points_ts on pln_points(ts);
create index if not exists ix_trd_apps_buy_id on trd_apps(buy_id);
create index if not exists ix_trd_app_lots_app_id on trd_app_lots(app_id);
create index if not exists ix_buy_refresh_queue_status_next_retry on buy_refresh_queue(status, next_retry_at);
