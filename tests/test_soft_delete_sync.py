"""Acceptance test for mirroring warehouse soft deletes to MongoDB."""

import os
from datetime import datetime, timezone
from uuid import uuid4

import pytest
from dagster import DefaultSensorStatus, Definitions
from motor.motor_asyncio import AsyncIOMotorClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from articles_suzaki.configuration.config import config
from articles_suzaki.ingestion.ingestion_metadata import build_metadata_updates
from articles_suzaki.ingestion.ingestion_news import build_news_updates
from articles_suzaki.orchestration import soft_deletions
from articles_suzaki.orchestration.definitions import defs
from articles_suzaki.orchestration.soft_deletions import warehouse_soft_delete_sensor
from articles_suzaki.orchestration.soft_deletions import sync_warehouse_soft_deletes
from articles_suzaki.transformation.staging import initialize_schema
from articles_suzaki.transformation.transform import transform_and_stage


@pytest.mark.asyncio
async def test_soft_delete_sync_marks_matching_mongo_document(monkeypatch):
    deleted_at = datetime(2024, 6, 1, 12, 0, tzinfo=timezone.utc)
    pending = [{
        "id": "guardian:article-1",
        "source": "guardian",
        "deleted_at": deleted_at,
    }]
    postgres_updates = []

    class Result:
        def mappings(self):
            return self

        def all(self):
            return pending

    class Connection:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def execute(self, statement, params=None):
            if "SELECT id, source, deleted_at" in str(statement):
                return Result()
            postgres_updates.append(params)

    class Engine:
        def connect(self):
            return Connection()

        def begin(self):
            return Connection()

    class Collection:
        def __init__(self):
            self.updates = []

        async def update_one(self, query, update):
            self.updates.append((query, update))
            return type("UpdateResult", (), {"matched_count": 1})()

    class Database:
        def __init__(self):
            self.collections = {"articles": Collection(), "metadata": Collection()}

        def __getitem__(self, name):
            return self.collections[name]

    database = Database()
    async def skip_schema(engine):
        return None

    monkeypatch.setattr(soft_deletions, "initialize_schema", skip_schema)
    monkeypatch.setattr(config, "mongo_coll_news", "articles")
    monkeypatch.setattr(config, "mongo_coll_metadata", "metadata")

    synced = await sync_warehouse_soft_deletes(Engine(), database)

    assert synced == 1
    expected = [({"id": "article-1"}, {"$set": {"deleted_at": deleted_at}})]
    assert database.collections["articles"].updates == expected
    assert database.collections["metadata"].updates == expected
    assert postgres_updates == [{
        "id": "guardian:article-1",
        "deleted_at": deleted_at,
    }]


def test_ingestion_updates_preserve_existing_soft_delete_tombstones():
    now = datetime(2024, 6, 1, 13, 0, tzinfo=timezone.utc)
    metadata = {
        "id": "article-1",
        "webTitle": "Article",
        "webUrl": "https://example.test/article",
        "sectionId": "world",
        "webPublicationDate": "2024-06-01T10:00:00Z",
    }

    metadata_update = build_metadata_updates([metadata], now)[0]["update"]
    news_update = build_news_updates([metadata], now)[0]["update"]

    for update in (metadata_update, news_update):
        assert "deleted_at" not in update["$set"]
        assert update["$setOnInsert"]["deleted_at"] is None


def test_soft_delete_sensor_is_registered_and_running():
    Definitions.validate_loadable(defs)
    assert warehouse_soft_delete_sensor.default_status == DefaultSensorStatus.RUNNING


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.getenv("ARTICLES_TEST_DATABASE_URL")
    or not os.getenv("ARTICLES_TEST_MONGO_URI"),
    reason="requires dedicated ARTICLES_TEST_DATABASE_URL and ARTICLES_TEST_MONGO_URI",
)
async def test_warehouse_soft_delete_is_mirrored_to_mongodb(monkeypatch):
    database_url = os.environ["ARTICLES_TEST_DATABASE_URL"]
    mongo_uri = os.environ["ARTICLES_TEST_MONGO_URI"]
    token = uuid4().hex
    mongo_database_name = f"articles_soft_delete_test_{token}"
    collection_name = "articles"
    source_id = f"test-{token}"
    warehouse_id = f"guardian:{source_id}"
    warehouse_pattern = f"guardian:test-{token}%"
    deleted_at = datetime(2024, 6, 1, 12, 0, tzinfo=timezone.utc)
    window_start = datetime(2024, 6, 1, tzinfo=timezone.utc)
    window_end = datetime(2024, 6, 2, tzinfo=timezone.utc)

    monkeypatch.setattr(config, "mongo_coll_news", collection_name)
    mongo_client = AsyncIOMotorClient(mongo_uri, tz_aware=True)
    mongo_database = mongo_client[mongo_database_name]
    collection = mongo_database[collection_name]
    engine = create_async_engine(database_url)
    schema_initialized = False

    try:
        await initialize_schema(engine)
        schema_initialized = True
        await collection.insert_one({
            "id": source_id,
            "webTitle": "Soft-deleted article",
            "webPublicationDate": "2024-06-01T10:00:00Z",
            "fields": {"bodyText": "Article content"},
            "deleted_at": None,
        })
        async with engine.begin() as connection:
            await connection.execute(
                text("""
                    INSERT INTO warehouse.articles
                        (id, title, published_at, source, batch_id, checksum)
                    VALUES
                        (:id, :title, :published_at, 'guardian', :batch_id, :checksum)
                """),
                {
                    "id": warehouse_id,
                    "title": "Soft-deleted article",
                    "published_at": datetime(2024, 6, 1, 10, 0, tzinfo=timezone.utc),
                    "batch_id": f"soft-delete-test-{token}",
                    "checksum": f"checksum-{token}",
                },
            )
            await connection.execute(
                text("""
                    UPDATE warehouse.articles
                    SET deleted_at = :deleted_at
                    WHERE id = :id
                """),
                {"deleted_at": deleted_at, "id": warehouse_id},
            )

        assert await sync_warehouse_soft_deletes(engine, mongo_database) == 1
        assert await sync_warehouse_soft_deletes(engine, mongo_database) == 0

        transform_metrics = await transform_and_stage(
            mongo_database,
            engine,
            f"soft-delete-transform-{token}",
            from_date=window_start,
            to_date=window_end,
        )

        async with engine.connect() as connection:
            result = await connection.execute(
                text("""
                    SELECT deleted_at, mongo_deleted_at
                    FROM warehouse.articles
                    WHERE id = :id
                """),
                {"id": warehouse_id},
            )
            warehouse_deleted_at, mongo_deleted_at = result.one()

        mongo_row = await collection.find_one({"id": source_id})
        assert warehouse_deleted_at == deleted_at
        assert mongo_deleted_at == deleted_at
        assert mongo_row is not None
        assert mongo_row["deleted_at"] == deleted_at
        assert await collection.count_documents({"id": source_id}) == 1
        assert transform_metrics["status"] == "empty"
    finally:
        if schema_initialized:
            async with engine.begin() as connection:
                await connection.execute(
                    text("DELETE FROM warehouse.articles WHERE id LIKE :pattern"),
                    {"pattern": warehouse_pattern},
                )
        await mongo_client.drop_database(mongo_database_name)
        mongo_client.close()
        await engine.dispose()
