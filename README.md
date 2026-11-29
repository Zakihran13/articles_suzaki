# Articles Suzaki

See [Dagster orchestration](docs/DAGSTER.md) for the jobs, launch configurations,
deployment, scheduling, and operational constraints.

## Pipeline overview

Articles are ingested from the Guardian API (or a mock source) into MongoDB,
transformed, and upserted into the PostgreSQL warehouse. Dagster orchestrates
the flow:

- `daily_full_pipeline_schedule` runs hourly (UTC) with the `mock` source and
  processes the current UTC date. Re-running a window upserts, so it does not
  create duplicate warehouse rows.
- `warehouse_soft_delete_sensor` polls every 30 seconds and mirrors warehouse
  soft-deletes (`warehouse.articles.deleted_at`) to MongoDB. Both require a
  running Dagster daemon.

## Soft deletes

Deleted articles are tombstoned, not removed. Setting `deleted_at` on a
warehouse row marks the matching MongoDB documents (metadata and news) with the
same timestamp; `mongo_deleted_at` records that the sync succeeded. Ingestion and
transformation preserve tombstones, so a deleted article is not restored.

To soft-delete one article manually in both stores:

```bash
uv run python scripts/delete_article.py 2026/11/29/d164c1c6 --dry-run  # preview
uv run python scripts/delete_article.py 2026/11/29/d164c1c6            # apply
```

Use `--purge` to physically remove the MongoDB documents instead, and
`--source` to change the warehouse ID prefix (default `guardian`).

## Tests

```bash
uv run pytest
```

Database-backed tests are skipped unless `ARTICLES_TEST_DATABASE_URL` and
`ARTICLES_TEST_MONGO_URI` point to disposable PostgreSQL and MongoDB instances.