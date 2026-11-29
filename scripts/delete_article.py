"""Soft-delete an article in the warehouse and in MongoDB.

Usage:
    uv run python scripts/delete_article.py 2026/11/29/d164c1c6 [--source guardian] [--purge] [--dry-run]

Following the MongoDB schema, the metadata and news documents are kept and their
deleted_at (and updated_at) fields are set. The warehouse row is kept with the
same deleted_at, and mongo_deleted_at is set so the soft-delete sensor has
nothing left to sync. With --purge, the MongoDB documents are physically removed
instead. The script is idempotent: rerunning it keeps the original timestamp.
"""

import argparse
import asyncio
from datetime import datetime, timezone

from sqlalchemy import text

from articles_suzaki.configuration.config import config
from articles_suzaki.transformation.staging import initialize_schema
from articles_suzaki.warehouse.client import (
    AsyncMongoDBConnection,
    get_async_mongodb,
    init_async_db,
)


async def delete_article(article_id: str, source: str, purge: bool, dry_run: bool) -> None:
    warehouse_id = f"{source}:{article_id}"
    collections = [config.mongo_coll_news, config.mongo_coll_metadata]
    if not all(collections):
        raise SystemExit("MONGO_COLL_NEWS and MONGO_COLL_METADATA must be configured")

    engine = init_async_db()
    try:
        await initialize_schema(engine)
        async with engine.connect() as connection:
            row = (await connection.execute(
                text("SELECT deleted_at FROM warehouse.articles WHERE id = :id"),
                {"id": warehouse_id},
            )).one_or_none()
        if row is None:
            print(f"warehouse: {warehouse_id} not found (nothing to soft-delete)")
        else:
            print(f"warehouse: {warehouse_id} found (deleted_at={row.deleted_at})")

        db = get_async_mongodb(config.mongo_db_name)
        for name in collections:
            count = await db[name].count_documents({"id": article_id})
            print(f"mongodb.{name}: {count} document(s) match")

        if dry_run:
            print("dry run: no changes made")
            return

        deleted_at = (row.deleted_at if row is not None else None) or datetime.now(timezone.utc)
        # Update MongoDB first so a failure leaves the warehouse row untouched
        # and the script can simply be rerun.
        for name in collections:
            if purge:
                result = await db[name].delete_many({"id": article_id})
                print(f"mongodb.{name}: deleted {result.deleted_count}")
            else:
                result = await db[name].update_many(
                    {"id": article_id, "deleted_at": None},
                    {"$set": {"deleted_at": deleted_at, "updated_at": deleted_at}},
                )
                print(f"mongodb.{name}: soft-deleted {result.modified_count}")

        if row is not None:
            async with engine.begin() as connection:
                await connection.execute(
                    text("""
                        UPDATE warehouse.articles
                        SET deleted_at = :deleted_at, mongo_deleted_at = :deleted_at
                        WHERE id = :id
                    """),
                    {"id": warehouse_id, "deleted_at": deleted_at},
                )
            print(f"warehouse: {warehouse_id} soft-deleted at {deleted_at.isoformat()}")
    finally:
        await engine.dispose()
        AsyncMongoDBConnection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("article_id", help="source article ID, e.g. 2026/11/29/d164c1c6")
    parser.add_argument("--source", default="guardian", help="warehouse ID prefix")
    parser.add_argument("--purge", action="store_true", help="physically delete the MongoDB documents")
    parser.add_argument("--dry-run", action="store_true", help="show matches only")
    args = parser.parse_args()
    asyncio.run(delete_article(args.article_id, args.source, args.purge, args.dry_run))


if __name__ == "__main__":
    main()
