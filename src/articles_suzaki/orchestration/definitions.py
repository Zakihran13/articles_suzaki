"""Dagster code location for the articles pipeline."""

from dagster import Definitions

from articles_suzaki.orchestration.jobs import (
    daily_full_pipeline, historical_full_pipeline, ingestion_only_pipeline, news_ingestion_only_pipeline,
    transformation_only_pipeline,
)
from articles_suzaki.orchestration.resources import PipelineResource
from articles_suzaki.orchestration.schedules import daily_schedule
from articles_suzaki.orchestration.soft_deletions import (
    warehouse_soft_delete_sensor, warehouse_soft_delete_sync_job,
)

defs = Definitions(
    jobs=[
        daily_full_pipeline, historical_full_pipeline, ingestion_only_pipeline, news_ingestion_only_pipeline,
        transformation_only_pipeline, warehouse_soft_delete_sync_job,
    ],
    schedules=[daily_schedule],
    sensors=[warehouse_soft_delete_sensor],
    resources={"pipeline": PipelineResource()},
)
