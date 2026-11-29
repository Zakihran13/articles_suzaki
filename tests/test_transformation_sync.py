"""Integration test for windowed transformation updates, deletes, and reruns."""

import os
from datetime import datetime, timezone
from uuid import uuid4

import pytest
from motor.motor_asyncio import AsyncIOMotorClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from articles_suzaki.configuration.config import config
from articles_suzaki.transformation.staging import initialize_schema
from articles_suzaki.transformation.transform import transform_and_stage


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.getenv("ARTICLES_TEST_DATABASE_URL")
    or not os.getenv("ARTICLES_TEST_MONGO_URI"),
    reason="requires dedicated ARTICLES_TEST_DATABASE_URL and ARTICLES_TEST_MONGO_URI",
)
async def test_windowed_transform_updates_and_reruns_without_duplicates(monkeypatch):
    """Run against disposable test services; source deletions are not propagated."""
    database_url = os.environ["ARTICLES_TEST_DATABASE_URL"]
    mongo_uri = os.environ["ARTICLES_TEST_MONGO_URI"]
    token = uuid4().hex
    mongo_database_name = f"articles_transform_test_{token}"
    collection_name = "articles"
    id_prefix = f"test-{token}-"
    warehouse_pattern = f"guardian:{id_prefix}%"
    start = datetime(2024, 6, 1, tzinfo=timezone.utc)
    end = datetime(2024, 6, 2, tzinfo=timezone.utc)

    monkeypatch.setattr(config, "mongo_coll_news", collection_name)
    mongo_client = AsyncIOMotorClient(mongo_uri)
    mongo_database = mongo_client[mongo_database_name]
    collection = mongo_database[collection_name]
    engine = create_async_engine(database_url)
    schema_initialized = False

    async def source_count() -> int:
        return await collection.count_documents({
            "webPublicationDate": {
                "$gte": start.strftime("%Y-%m-%dT%H:%M:%S"),
                "$lt": end.strftime("%Y-%m-%dT%H:%M:%S"),
            },
        })

    async def warehouse_rows() -> dict[str, dict]:
        async with engine.connect() as connection:
            result = await connection.execute(
                text("""
                    SELECT id, title, content, deleted_at
                    FROM warehouse.articles
                    WHERE id LIKE :pattern
                """),
                {"pattern": warehouse_pattern},
            )
            return {row["id"]: dict(row) for row in result.mappings()}

    async def run(batch_number: int) -> dict:
        return await transform_and_stage(
            mongo_database,
            engine,
            f"transform-test-{token}-{batch_number}",
            from_date=start,
            to_date=end,
            extract_batch_size=10,
            minibatch_size=10,
        )

    raw_ids = [f"{id_prefix}{suffix}" for suffix in ("a", "b", "c")]
    modified_at = "2024-06-01T11:00:00Z"
    raw_articles = [
        {
            "id": article_id,
            "webTitle": f"Title {suffix}",
            "webPublicationDate": f"2024-06-01T10:0{index}:00Z",
            "fields": {
                "bodyText": f"Content {suffix}",
                "lastModified": modified_at,
            },
        }
        for index, (article_id, suffix) in enumerate(zip(raw_ids, ("a", "b", "c")))
    ]

    try:
        await initialize_schema(engine)
        schema_initialized = True
        await collection.insert_many(raw_articles)

        first_metrics = await run(1)
        first_rows = await warehouse_rows()
        assert await source_count() == 3
        assert len(first_rows) == 3
        assert first_metrics["inserted"] == 3

        await collection.update_one(
            {"id": raw_ids[0]},
            {"$set": {
                "webTitle": "Updated title a",
                "fields.bodyText": "Updated content a",
                "fields.lastModified": "2024-06-01T12:00:00Z",
            }},
        )
        await collection.delete_one({"id": raw_ids[1]})

        second_metrics = await run(2)
        second_rows = await warehouse_rows()
        assert await source_count() == 2
        assert len(second_rows) == 3
        assert second_rows[f"guardian:{raw_ids[0]}"]["title"] == "Updated title a"
        assert second_rows[f"guardian:{raw_ids[0]}"]["content"] == "Updated content a"
        assert second_rows[f"guardian:{raw_ids[1]}"]["deleted_at"] is None
        assert second_metrics["inserted"] == 0
        assert second_metrics["updated"] == 1
        assert second_metrics["unchanged"] == 1

        third_metrics = await run(3)
        third_rows = await warehouse_rows()
        assert await source_count() == 2
        assert len(third_rows) == 3
        assert len(set(third_rows)) == 3
        assert third_metrics["inserted"] == 0
        assert third_metrics["updated"] == 0
        assert third_metrics["unchanged"] == 2
    finally:
        if schema_initialized:
            async with engine.begin() as connection:
                await connection.execute(
                    text("DELETE FROM staging.articles WHERE id LIKE :pattern"),
                    {"pattern": warehouse_pattern},
                )
                await connection.execute(
                    text("DELETE FROM warehouse.articles WHERE id LIKE :pattern"),
                    {"pattern": warehouse_pattern},
                )
        await mongo_client.drop_database(mongo_database_name)
        mongo_client.close()
        await engine.dispose()
