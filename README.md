# goszakup-parser 

## Что делает
- bootstrap `TrdBuy` по месяцам с `2016-01-01`
- incremental по `TrdBuy.lastUpdateDate`
- safety-net по `Lots.lastUpdateDate` и `Plans.timestamp`
- полный refresh bundle на каждый `buy_id`
- upsert + mark-and-sweep без hard delete
- отдельные таблицы под `FileTrdBuy` и `FileLots`
- хранит `minio_path` nullable для будущего скачивания файлов

## Модули
- `app/core/config.py` — env и runtime-настройки
- `app/core/logging.py` — логирование
- `app/core/db.py` — engine/session и `init_db()`
- `app/core/utils.py` — даты, чанки, хэши
- `app/core/queries.py` — GraphQL запросы
- `app/core/graphql.py` — HTTP/GraphQL клиент с retry и пагинацией
- `app/models/entities.py` — ORM-модели таблиц
- `app/repositories/sync_state.py` — watermark-и
- `app/repositories/refresh_queue.py` — очередь refresh по `buy_id`
- `app/repositories/upserts.py` — upsert/replace logic
- `app/services/discovery.py` — bootstrap и incremental discovery
- `app/services/hydrator.py` — гидратация bundle по `buy_id`
- `app/services/parser.py` — orchestration
- `app/main.py` — entrypoint

## Важные нюансы схемы
- `TrdAppFiltersInput.buyId` — scalar, поэтому заявки запрашиваются по одному `buy_id`.
- `LotsFiltersInput.trdBuyId` — массив, поэтому лоты батчатся по нескольким объявлениям.
- `PlansFiltersInput.timestamp` подходит для delta по планам.
- `FileTrdBuy.objectId` — массив, а `FileLots.objectId` — одиночный ID.

## Что можно расширить потом
- отдельный consumer для скачивания файлов в MinIO
- metrics/prometheus
- sharding refresh-queue на несколько инстансов
- материализованное отображение истории изменений

## Как запустить
Docker compose up --build -d

при первом запуске

`Get-Content -Raw .\migrations\001_init.sql | docker compose exec -T postgres psql -U postgres -d goszakup`
`Get-Content -Raw .\migrations\002_index.sql | docker compose exec -T postgres psql -U postgres -d goszakup`
или для линукса

`docker compose exec -T postgres psql -U postgres -d goszakup < migrations/001_init.sql`
`docker compose exec -T postgres psql -U postgres -d goszakup < migrations/002_index.sql`