# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""Warehouse loader: topic payloads become RAW tables, and reloading changes nothing."""
from __future__ import annotations

import pytest

duckdb = pytest.importorskip("duckdb")

from src.consumer.ncci_gate import NCCIGate  # noqa: E402
from src.warehouse.load import build_rows, sample_payloads, write  # noqa: E402


@pytest.fixture(scope="module")
def loaded():
    gate = NCCIGate()
    gate.load()
    claims, actions, outcomes = sample_payloads(gate, n=300)
    return build_rows(claims, actions, outcomes, gate)


def test_every_claim_has_a_gate_decision_and_an_outcome(loaded):
    claim_ids = {r["CLAIM_ID"] for r in loaded["CLAIM_EVENTS"]}
    assert {r["CLAIM_ID"] for r in loaded["GATE_DECISIONS"]} == claim_ids
    assert {r["CLAIM_ID"] for r in loaded["ADJUDICATION_OUTCOMES"]} == claim_ids


def test_every_scored_claim_has_an_audit_row(loaded):
    scored = {r["CLAIM_ID"] for r in loaded["LLM_SCORING_RESULTS"]}
    assert scored and scored <= {r["CLAIM_ID"] for r in loaded["ACTION_LOG"]}
    acted = [r for r in loaded["ACTION_LOG"] if r["ACTION_TAKEN"] != "pass"]
    assert acted and all(r["GOVERNING_RULE_CITED"] for r in acted)


def test_loading_twice_gives_the_same_warehouse(loaded, tmp_path):
    db = tmp_path / "rcm.duckdb"
    first = write(loaded, db)
    assert write(loaded, db) == first
    with duckdb.connect(str(db), read_only=True) as con:
        assert con.execute("select count(*) from raw.CLAIM_EVENTS").fetchone()[0] == first["CLAIM_EVENTS"]
