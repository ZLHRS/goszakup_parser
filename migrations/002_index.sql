CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_pln_points_ref_enstru_code_like
ON pln_points (ref_enstru_code text_pattern_ops);

CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_lot_plan_links_plan_id_lot_id
ON lot_plan_links (plan_id, lot_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_trd_buys_publish_date_id
ON trd_buys (publish_date, id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_file_trd_buy_trd_buy_id_id
ON file_trd_buy (trd_buy_id, id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_file_lots_lot_id_id
ON file_lots (lot_id, id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_contracts_trd_buy_id_id
ON contracts (trd_buy_id, id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_file_contracts_contract_id_id
ON file_contracts (contract_id, id);
create index if not exists ix_trd_app_lots_lot_id_app_id ON public.trd_app_lots(lot_id, app_id);