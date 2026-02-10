create table if not exists ingestion_watermark(
pipeline_name text primary key,
last_watermark_ts timestamp not null,
updated_at timestamp not null default now());
