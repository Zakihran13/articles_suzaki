"""Dagster polling and synchronization for warehouse soft-deletes."""

from dagster import (
    Backoff,
    DefaultSensorStatus,
    OpExecutionContext,
    RetryPolicy,
    RunRequest,
    SkipReason,
    job,
    op,
    sensor,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine
from motor.motor_asyncio import AsyncIOMotorDatabase

from articles_suzaki.configuration.config import config
from articles_suzaki.orchestration.resources import PipelineResource
from articles_suzaki.transformation.staging import initialize_schema


PENDING_SOFT_DELETES = text("""
    SELECT id, source, deleted_at
    FROM warehouse.articles
    WHERE deleted_at IS NOT NULL
      AND mongo_deleted_at IS DISTINCT FROM deleted_at
    ORDER BY deleted_at, id
""")


async def has_pending_warehouse_soft_deletes(engine: AsyncEngine) -> bool:
    """Return whether any warehouse tombstones still need MongoDB synchronization."""
    await initialize_schema(engine)  # adds mongo_deleted_at to existing databases
    async with engine.connect() as connection:
        result = await connection.execute(text("""
            SELECT EXISTS (
                SELECT 1
                FROM warehouse.articles
                WHERE deleted_at IS NOT NULL
                  AND mongo_deleted_at IS DISTINCT FROM deleted_at
            )
        """))
        return result.scalar_one()


async def sync_warehouse_soft_deletes(
    engine: AsyncEngine,
    mongo_db: AsyncIOMotorDatabase,
) -> int:
    """Mark matching MongoDB documents deleted and record successful syncs."""
    if not config.mongo_coll_news:
        raise ValueError("MONGO_COLL_NEWS must be configured for soft-delete sync")

    await initialize_schema(engine)

    async with engine.connect() as connection:
        result = await connection.execute(PENDING_SOFT_DELETES)
        pending = result.mappings().all()

    collection = mongo_db[config.mongo_coll_news]
    metadata_collection = (
        mongo_db[config.mongo_coll_metadata] if config.mongo_coll_metadata else None
    )
    synced = 0
    for row in pending:
        prefix = f"{row['source']}:"
        article_id = row["id"]
        if not article_id.startswith(prefix) or not article_id[len(prefix):]:
            raise ValueError(
                f"Warehouse article ID {article_id!r} does not match source "
                f"{row['source']!r}"
            )

        source_id = article_id[len(prefix):]
        result = await collection.update_one(
            {"id": source_id},
            {"$set": {"deleted_at": row["deleted_at"]}},
        )
        if result.matched_count != 1:
            raise RuntimeError(
                f"MongoDB article {source_id!r} was not found for warehouse "
                f"soft-delete {article_id!r}"
            )

        if metadata_collection is not None:
            await metadata_collection.update_one(
                {"id": source_id},
                {"$set": {"deleted_at": row["deleted_at"]}},
            )

        async with engine.begin() as connection:
            await connection.execute(text("""
                UPDATE warehouse.articles
                SET mongo_deleted_at = :deleted_at
                WHERE id = :id
                  AND deleted_at = :deleted_at
            """), {"id": article_id, "deleted_at": row["deleted_at"]})
        synced += 1

    return synced


@op(retry_policy=RetryPolicy(max_retries=2, delay=10, backoff=Backoff.EXPONENTIAL))
def sync_soft_deletes(context: OpExecutionContext, pipeline: PipelineResource) -> None:
    """Apply pending soft-deletes and leave failures available for retry."""
    synced = pipeline.sync_soft_deletes()
    context.log.info("Mirrored %s warehouse soft-deletes to MongoDB", synced)


@job
def warehouse_soft_delete_sync_job() -> None:
    sync_soft_deletes()


@sensor(
    job=warehouse_soft_delete_sync_job,
    minimum_interval_seconds=30,
    required_resource_keys={"pipeline"},
    default_status=DefaultSensorStatus.RUNNING,
    description="Poll for warehouse soft-deletes and mirror them to MongoDB.",
)
def warehouse_soft_delete_sensor(context):
    if context.resources.pipeline.has_pending_soft_deletes():
        return RunRequest()
    return SkipReason("No pending warehouse soft-deletes.")
