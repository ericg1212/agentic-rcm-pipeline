# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""Dagster wiring: definitions load, and the sensor acts once per batch of outcomes."""
from __future__ import annotations

import pytest

dagster = pytest.importorskip("dagster")

from src.action.kill_switch import KillSwitch  # noqa: E402
from src.dagster_jobs import definitions  # noqa: E402


def test_definitions_expose_the_job_sensor_and_schedule():
    assert definitions.defs.get_job_def("warehouse_job")
    assert definitions.defs.get_sensor_def("denial_spike_sensor")
    assert len(definitions.defs.schedules) == 1


def test_sensor_skips_when_no_new_outcomes_arrived(monkeypatch):
    monkeypatch.setattr(definitions, "read_outcomes", lambda: [])
    monkeypatch.setattr(definitions, "build_kill_switch", KillSwitch)
    context = dagster.build_sensor_context()
    assert "no_spike" in definitions.denial_spike_sensor(context).skip_message
    assert context.cursor == "0"
    assert definitions.denial_spike_sensor(context).skip_message == "no new outcomes"
