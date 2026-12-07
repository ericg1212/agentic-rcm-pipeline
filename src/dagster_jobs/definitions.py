# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Dagster orchestration: `dagster dev -m src.dagster_jobs.definitions`

  raw_warehouse -> dbt_models   hourly asset job
  denial_spike_sensor           runs the self-healing check when new outcomes arrive

The sensor keeps the outcome count as its cursor, so it acts once per batch of
new evidence and does not re-trip the kill-switch after an operator resets it.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess

from dagster import (
    AssetSelection,
    Definitions,
    ScheduleDefinition,
    SensorEvaluationContext,
    SkipReason,
    asset,
    define_asset_job,
    sensor,
)

from src.action.kill_switch_store import build_kill_switch
from src.config.settings import ROOT, KafkaConfig
from src.dagster_jobs.sensors import SelfHealingSensor
from src.feedback.outcome_store import AdjudicationOutcomeStore, OutcomeRecord
from src.warehouse import load
from src.warehouse.topics import read_topic


@asset
def raw_warehouse() -> None:
    """Rebuild the RAW tables. WAREHOUSE_SAMPLE=true needs no broker."""
    load.main(["--sample"] if os.getenv("WAREHOUSE_SAMPLE", "false").lower() == "true" else [])


@asset(deps=[raw_warehouse])
def dbt_models() -> None:
    """Build and test every dbt model."""
    dbt_dir = ROOT / "dbt"
    if not (dbt_dir / "profiles.yml").exists():
        shutil.copy(dbt_dir / "profiles.yml.example", dbt_dir / "profiles.yml")
    subprocess.run(["dbt", "build", "--profiles-dir", "."], cwd=dbt_dir, check=True)  # nosec B603 B607


warehouse_job = define_asset_job("warehouse_job", selection=AssetSelection.assets(raw_warehouse, dbt_models))


def read_outcomes() -> list[dict]:
    return read_topic(KafkaConfig.TOPIC_ADJUDICATIONS, lambda msg: json.loads(msg.value().decode("utf-8")))


@sensor(job=warehouse_job, minimum_interval_seconds=60)
def denial_spike_sensor(context: SensorEvaluationContext):
    outcomes = read_outcomes()
    if str(len(outcomes)) == context.cursor:
        return SkipReason("no new outcomes")
    store = AdjudicationOutcomeStore()
    for outcome in outcomes:
        store.record_outcome(OutcomeRecord(**outcome))
    result = SelfHealingSensor(store, build_kill_switch()).check()
    context.update_cursor(str(len(outcomes)))
    return SkipReason(f"{result.diagnosis}: {result.remediation_taken}")


defs = Definitions(
    assets=[raw_warehouse, dbt_models],
    jobs=[warehouse_job],
    sensors=[denial_spike_sensor],
    schedules=[ScheduleDefinition(job=warehouse_job, cron_schedule="0 * * * *")],
)
