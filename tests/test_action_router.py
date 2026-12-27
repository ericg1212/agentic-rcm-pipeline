# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Tests for Layer 3 — ActionRouter, KillSwitch, AppendOnlyAuditLog, corrections.
"""
from __future__ import annotations

import itertools
import re
import sqlite3
from datetime import datetime, timezone

import pytest

from src.action.audit import AuditRecord, AppendOnlyAuditLog
from src.action.corrections import attempt_modifier_correction
from src.action.kill_switch import KillSwitch
from src.action.router import ActionRouter
from src.config.settings import ROOT, ActionConfig
from src.consumer.ncci_gate import NCCIGate, Route
from src.generator.claim_generator import ClaimGenerator
from src.reasoning.scorer import ScoringResult


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def gate():
    """The real rules gate, so these tests only see claims the pipeline can produce."""
    loaded = NCCIGate()
    loaded.load()
    return loaded


@pytest.fixture()
def auto_correct_on(monkeypatch):
    monkeypatch.setattr(ActionConfig, "AUTO_CORRECT_ENABLED", True)


@pytest.fixture()
def router():
    return ActionRouter()


def _make_scoring_result(
    risk_score: int = 40,
    confidence: float = 0.85,
    action: str = "flag",
    denial_code: str | None = "CO-97",
    used_fallback: bool = False,
) -> ScoringResult:
    return ScoringResult(
        score_id="score-001",
        claim_id="claim-001",
        scored_at=datetime.now(timezone.utc),
        model_id="claude-sonnet-5",
        prompt_version="v1.0.0",
        ncci_edit_version="2026Q3",
        input_hash="abc123",
        risk_score=risk_score,
        risk_score_norm=risk_score / 100.0,
        confidence=confidence,
        predicted_denial_code=denial_code,
        driving_fields=["procedure_codes", "modifiers"],
        recommended_action=action,
        rationale="Test rationale for billing team.",
        tool_calls=[],
        latency_ms=120,
        used_fallback=used_fallback,
    )


def _make_claim(
    charge: float = 200.0,
    is_holdout: bool = False,
    modifiers: list | None = None,
    procedure_codes: list | None = None,
) -> dict:
    return {
        "claim_id": "claim-001",
        "service_date": "2026-06-17",
        "provider_npi": "1003000126",
        "payer_id": "MEDICARE_FFS",
        "claim_type": "professional",
        "place_of_service": "11",
        "procedure_codes": procedure_codes or ["93000", "93005"],
        "diagnosis_codes": ["I10"],
        "modifiers": modifiers or [],
        "units": 1,
        "submitted_charge": str(charge),
        "ncci_edit_version": "2026Q3",
        "is_holdout": is_holdout,
    }


VISIT_PAIR = ["20610", "99213"]      # indicator 1: fixable, one code is a visit
PROCEDURE_PAIR = ["11042", "97597"]  # indicator 1: fixable, neither code is a visit
BANNED_PAIR = ["93000", "93005"]     # indicator 0: no modifier is ever valid


# ---------------------------------------------------------------------------
# KillSwitch
# ---------------------------------------------------------------------------

def test_kill_switch_inactive_by_default():
    ks = KillSwitch()
    assert ks.is_active is False
    assert ks.reason is None


def test_kill_switch_activate():
    ks = KillSwitch()
    ks.activate("drift_breach")
    assert ks.is_active is True
    assert ks.reason == "drift_breach"
    assert ks.activation_count == 1


def test_kill_switch_deactivate():
    ks = KillSwitch()
    ks.activate("manual")
    ks.deactivate()
    assert ks.is_active is False
    assert ks.reason is None


def test_kill_switch_idempotent_activate():
    ks = KillSwitch()
    ks.activate("reason1")
    ks.activate("reason2")  # second call should not increment count
    assert ks.activation_count == 1


# ---------------------------------------------------------------------------
# AppendOnlyAuditLog
# ---------------------------------------------------------------------------

def test_audit_log_append_and_len():
    log = AppendOnlyAuditLog()
    record = AuditRecord(
        action_id="a1", claim_id="c1", score_id="s1",
        action_taken="flag", action_timestamp="2026-06-17T10:00:00",
        confidence=0.85, risk_score=40, governing_rule_cited=None,
        correction_applied=None, escalation_draft=None,
        reversible=True, kill_switch_active=False,
    )
    log.append(record)
    assert len(log) == 1


def test_audit_log_records_for_claim():
    log = AppendOnlyAuditLog()
    for i in range(3):
        log.append(AuditRecord(
            action_id=f"a{i}", claim_id="c1" if i < 2 else "c2",
            score_id=None, action_taken="flag",
            action_timestamp="2026-06-17T10:00:00",
            confidence=None, risk_score=None, governing_rule_cited=None,
            correction_applied=None, escalation_draft=None,
            reversible=True, kill_switch_active=False,
        ))
    assert len(log.records_for_claim("c1")) == 2
    assert len(log.records_for_claim("c2")) == 1


def test_audit_log_auto_correct_rate():
    log = AppendOnlyAuditLog()
    for action in ["auto_correct", "flag", "flag", "flag"]:
        log.append(AuditRecord(
            action_id=str(id(action)), claim_id="c1", score_id=None,
            action_taken=action, action_timestamp="2026-06-17T10:00:00",
            confidence=None, risk_score=None, governing_rule_cited=None,
            correction_applied=None, escalation_draft=None,
            reversible=True, kill_switch_active=False,
        ))
    assert log.auto_correct_rate() == pytest.approx(0.25)


# ---------------------------------------------------------------------------
# Corrections
# ---------------------------------------------------------------------------

def test_modifier_correction_adds_59(gate):
    claim = _make_claim(procedure_codes=PROCEDURE_PAIR)
    result = attempt_modifier_correction(claim, gate.evaluate(claim))
    assert result is not None
    assert result.correction_type == "add_missing_modifier"
    assert result.after_value == ["59"]
    assert "11042-97597" in result.governing_rule_cited
    assert claim["modifiers"] == []  # the input is never changed
    assert result.corrected_claim["modifiers"] == ["59"]
    assert gate.evaluate(result.corrected_claim).route == Route.AMBIGUOUS


def test_modifier_correction_uses_25_when_the_pair_has_a_visit(gate):
    claim = _make_claim(procedure_codes=VISIT_PAIR)
    result = attempt_modifier_correction(claim, gate.evaluate(claim))
    assert result is not None and result.after_value == ["25"]
    assert gate.evaluate(result.corrected_claim).route == Route.AMBIGUOUS


def test_modifier_correction_blocked_by_hard_ban(gate):
    claim = _make_claim(procedure_codes=BANNED_PAIR)
    assert attempt_modifier_correction(claim, gate.evaluate(claim)) is None


def test_modifier_correction_skipped_when_modifier_present(gate):
    claim = _make_claim(procedure_codes=VISIT_PAIR, modifiers=["59"])
    assert attempt_modifier_correction(claim, gate.evaluate(claim)) is None


def test_example_settings_file_matches_the_defaults():
    """Copying .env.example to .env is a setup step; blank thresholds used to stop every command."""
    text = (ROOT / ".env.example").read_text(encoding="utf-8-sig")
    example = dict(re.findall(r"^(AUTO_CORRECT_\w+|ESCALATE_RISK_MIN)=(.*)$", text, re.M))
    assert example["AUTO_CORRECT_ENABLED"] == str(ActionConfig.AUTO_CORRECT_ENABLED).lower() == "false"
    for name in ("AUTO_CORRECT_CONFIDENCE_MIN", "AUTO_CORRECT_MAX_CHARGE", "ESCALATE_RISK_MIN"):
        assert float(example[name]) == getattr(ActionConfig, name), name


# ---------------------------------------------------------------------------
# ActionRouter — routing logic
# ---------------------------------------------------------------------------

def test_holdout_claim_passes_without_action(router, gate):
    claim = _make_claim(is_holdout=True)
    score = _make_scoring_result(risk_score=80, action="flag")
    decision = router.route(claim, score, gate.evaluate(claim))
    assert decision.action_taken == "pass"


def test_kill_switch_forces_flag(router, gate):
    router.kill_switch.activate("test")
    claim = _make_claim()
    score = _make_scoring_result(risk_score=10, confidence=0.99, action="auto_correct")
    decision = router.route(claim, score, gate.evaluate(claim))
    assert decision.action_taken == "flag"
    assert decision.kill_switch_active is True


def test_escalation_gate_overrides_auto_correct(router, gate):
    threshold = int(ActionConfig.ESCALATE_RISK_MIN * 100)
    claim = _make_claim(charge=100.0)
    score = _make_scoring_result(
        risk_score=threshold + 1,
        confidence=0.99,
        action="auto_correct",
    )
    decision = router.route(claim, score, gate.evaluate(claim))
    assert decision.action_taken == "escalate"


def test_auto_correct_fires_only_when_switched_on(router, gate, monkeypatch):
    """Off, the fix goes to a person as a proposal. On, it is applied and cited."""
    claim = _make_claim(charge=200.0, procedure_codes=VISIT_PAIR)
    score = _make_scoring_result(
        risk_score=50,
        confidence=ActionConfig.AUTO_CORRECT_CONFIDENCE_MIN,
        action="auto_correct",
    )
    proposed = router.route(claim, score, gate.evaluate(claim))
    assert proposed.action_taken == "flag"
    assert proposed.corrected_claim is None and proposed.correction_applied is None
    assert "Add modifier 25. NOT APPLIED." in proposed.escalation_draft

    monkeypatch.setattr(ActionConfig, "AUTO_CORRECT_ENABLED", True)
    applied = router.route(claim, score, gate.evaluate(claim))
    assert applied.action_taken == "auto_correct"
    assert "20610-99213" in applied.governing_rule_cited
    assert applied.reversible is True
    assert applied.corrected_claim["modifiers"] == ["25"]


def test_auto_correct_blocked_by_low_confidence(router, gate, auto_correct_on):
    claim = _make_claim(charge=200.0, procedure_codes=VISIT_PAIR)
    score = _make_scoring_result(
        risk_score=50,
        confidence=ActionConfig.AUTO_CORRECT_CONFIDENCE_MIN - 0.01,
        action="auto_correct",
    )
    assert router.route(claim, score, gate.evaluate(claim)).action_taken == "flag"


def test_auto_correct_blocked_by_high_charge(router, gate, auto_correct_on):
    claim = _make_claim(charge=ActionConfig.AUTO_CORRECT_MAX_CHARGE + 1, procedure_codes=VISIT_PAIR)
    score = _make_scoring_result(
        risk_score=50,
        confidence=ActionConfig.AUTO_CORRECT_CONFIDENCE_MIN,
        action="auto_correct",
    )
    assert router.route(claim, score, gate.evaluate(claim)).action_taken == "flag"


def test_flag_action_routes_to_flag(router, gate):
    claim = _make_claim()
    score = _make_scoring_result(risk_score=60, action="flag")
    decision = router.route(claim, score, gate.evaluate(claim))
    assert decision.action_taken == "flag"
    assert "REVIEW DRAFT" in decision.escalation_draft
    assert score.rationale in decision.escalation_draft


def test_escalate_builds_draft(router, gate):
    threshold = int(ActionConfig.ESCALATE_RISK_MIN * 100)
    claim = _make_claim()
    score = _make_scoring_result(risk_score=threshold + 5, action="hold")
    decision = router.route(claim, score, gate.evaluate(claim))
    assert decision.action_taken == "escalate"
    assert decision.escalation_draft is not None
    assert "ESCALATION DRAFT" in decision.escalation_draft
    assert "BILLING GUIDANCE" in decision.escalation_draft
    assert score.rationale in decision.escalation_draft
    assert decision.reversible is False


def test_model_escalate_below_risk_floor_reaches_a_human(router, gate):
    claim = _make_claim()
    decision = router.route(claim, _make_scoring_result(risk_score=60, action="escalate"), gate.evaluate(claim))
    assert decision.action_taken == "escalate"
    assert decision.escalation_draft is not None
    assert decision.governing_rule_cited


def test_unrecognised_action_is_flagged_not_passed(router, gate):
    claim = _make_claim()
    decision = router.route(claim, _make_scoring_result(risk_score=10, action="something_new"), gate.evaluate(claim))
    assert decision.action_taken == "flag"


def test_routing_safety_rules_hold_for_every_combination(gate, monkeypatch):
    """Every claim shape x action x risk x confidence x charge x kill switch x holdout x auto-correct setting."""
    floor = int(ActionConfig.ESCALATE_RISK_MIN * 100)
    min_conf = ActionConfig.AUTO_CORRECT_CONFIDENCE_MIN
    max_charge = ActionConfig.AUTO_CORRECT_MAX_CHARGE
    shapes = [(BANNED_PAIR, []), (VISIT_PAIR, []), (VISIT_PAIR, ["59"]), (["99213"], [])]
    cases = itertools.product(
        shapes,
        ["auto_correct", "flag", "hold", "escalate", "pass", "something_new"],
        [0, floor - 1, floor, 100],
        [min_conf - 0.01, min_conf],
        [max_charge, max_charge + 0.01],
        [False, True],  # kill switch
        [False, True],  # holdout
        [False, True],  # auto-correct enabled
    )
    corrected = 0
    for case in cases:
        (codes, modifiers), action, risk, conf, charge, killed, holdout, enabled = case
        monkeypatch.setattr(ActionConfig, "AUTO_CORRECT_ENABLED", enabled)
        router = ActionRouter()
        if killed:
            router.kill_switch.activate("test")
        score = _make_scoring_result(risk_score=risk, confidence=conf, action=action)
        claim = _make_claim(charge=charge, is_holdout=holdout, modifiers=modifiers, procedure_codes=codes)
        taken = router.route(claim, score, gate.evaluate(claim)).action_taken

        if holdout:
            assert taken == "pass", case
            continue
        assert taken != "pass", case  # only the holdout arm skips review
        if taken == "auto_correct":
            corrected += 1
            assert enabled and codes == VISIT_PAIR and not modifiers, case
            assert action == "auto_correct" and not killed and risk < floor, case
            assert conf >= min_conf and charge <= max_charge, case
        if not killed and (action == "escalate" or risk >= floor):
            assert taken == "escalate", case
    assert corrected == 2  # the two risk levels under the floor, everything else blocked


def test_every_route_call_appends_a_complete_audit_record(router, gate):
    claim = _make_claim()
    for _ in range(5):
        router.route(claim, _make_scoring_result(), gate.evaluate(claim))
    assert len(router.audit_log) == 5
    record = list(router.audit_log)[0]
    assert record.action_id is not None
    assert record.claim_id == "claim-001"
    assert record.score_id == "score-001"
    assert record.action_timestamp is not None


def test_model_never_submits_or_changes_a_generated_claim(gate):
    """Default settings: 2,000 generated claims, every answer the model could give, all end with a person."""
    generator = ClaimGenerator(seed=42)
    router = ActionRouter()
    for _ in range(2_000):
        claim = generator.generate_one().to_dict()
        decision = gate.evaluate(claim)
        if claim["is_holdout"] or decision.route == Route.PASS:
            continue
        for action in ("auto_correct", "flag", "hold", "escalate", "pass"):
            routed = router.route(claim, _make_scoring_result(risk_score=10, confidence=0.99, action=action), decision)
            assert routed.action_taken in {"flag", "escalate"}, (claim, action)
            assert routed.corrected_claim is None and routed.escalation_draft


def test_risk_mart_reports_the_action_taken_not_the_recommendation():
    """The mart's SQL on three claims: one the router overruled, one holdout, one cleared by the rules."""
    sql = (ROOT / "dbt" / "models" / "marts" / "fct_claim_risk_scores.sql").read_text(encoding="utf-8-sig")
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    sql = re.sub(r"\{\{\s*(?:ref\('|source\('raw',\s*')(\w+)'\)\s*\}\}", r"\1", sql)
    con = sqlite3.connect(":memory:")
    con.executescript("""
        create table stg_claim_events (claim_id, event_time, service_date, provider_npi, payer_id, claim_type,
            place_of_service, submitted_charge_usd, ncci_edit_version, is_holdout);
        create table stg_gate_decisions (claim_id, gate_route, risk_score, deterministic_carc, is_pass,
            requires_intervention);
        create table stg_llm_scoring_results (claim_id, score_id, model_id, prompt_version, risk_score, confidence,
            predicted_denial_code, driving_fields_str, recommended_action, rationale, latency_ms, input_tokens,
            output_tokens, is_auto_correct, is_escalate);
        create table ACTION_LOG (action_id, claim_id, action_taken, action_timestamp);
        insert into stg_claim_events (claim_id, is_holdout) values ('scored', 0), ('holdout', 1), ('clean', 0);
        insert into stg_gate_decisions (claim_id, gate_route) values
            ('scored', 'ambiguous'), ('holdout', 'hard_fail'), ('clean', 'pass');
        insert into stg_llm_scoring_results (claim_id, score_id, recommended_action) values ('scored', 's', 'auto_correct');
        insert into ACTION_LOG values ('a1', 'scored', 'escalate', '2026-01-01'), ('a2', 'scored', 'flag', '2026-01-02');
    """)
    con.row_factory = sqlite3.Row
    rows = {r["claim_id"]: r for r in con.execute(sql)}
    assert len(rows) == 3
    assert {k: r["final_action"] for k, r in rows.items()} == {"scored": "flag", "holdout": "pass", "clean": "pass"}
    assert rows["scored"]["recommended_action"] == "auto_correct"
