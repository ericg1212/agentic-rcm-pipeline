# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
One claim, start to finish: claims.raw -> rules gate -> claims.scored ->
scorer -> router -> audit record on claims.actions.

The gate, both consumers and the router are real. Kafka clients and the model
call are stubbed.
"""
from __future__ import annotations

import csv
import json
from datetime import datetime, timezone

import pytest

from src.action.kill_switch import KillSwitch
from src.action.router import ActionRouter
from src.config.settings import ROOT, GateConfig, KafkaConfig
from src.consumer.claim_consumer import ClaimConsumer
from src.consumer.ncci_gate import NCCIGate
from src.consumer.scoring_consumer import AuditWriteError, ScoringConsumer
from src.generator.producer import _build_producer
from src.reasoning.scorer import ScoringResult
from tests.test_claim_consumer import FakeConsumer, FakeMessage, FakeProducer


class CommitConsumer(FakeConsumer):
    def commit(self, message=None, asynchronous=False):
        self.commits += 1


class UnackedProducer(FakeProducer):
    def flush(self, timeout=None):
        return 1  # the broker never acknowledged


class StubScorer:
    def __init__(self):
        self.calls = 0

    def score(self, claim, gate_decision):
        self.calls += 1
        return ScoringResult(
            score_id="s-1", claim_id=claim["claim_id"], scored_at=datetime.now(timezone.utc),
            model_id="stub", prompt_version="test", ncci_edit_version="", input_hash="h",
            risk_score=90, risk_score_norm=0.9, confidence=0.95, predicted_denial_code="97",
            driving_fields=["units"], recommended_action="flag",
            rationale="Units exceed the unit limit.", tool_calls=[], latency_ms=1,
        )


def _over_limit_claim() -> dict:
    """A high-value claim that breaks a real unit limit from the seed file."""
    with open(ROOT / "data" / "ncci" / "seed_mue.csv", encoding="utf-8-sig") as f:
        row = next(csv.DictReader(line for line in f if not line.startswith("#")))
    return {
        "claim_id": "e2e-1", "payer_id": "PAYER-1", "is_holdout": False,
        "procedure_codes": [row["hcpcs_code"]], "modifiers": [], "diagnosis_codes": ["E11.9"],
        "units": int(row["mue_value"]) + 5,
        "submitted_charge": str(GateConfig.HIGH_VALUE_CHARGE_USD + 600),
    }


def _scored_message(claim: dict) -> FakeMessage:
    """Run the first consumer for real and return what it put on claims.scored."""
    first = ClaimConsumer(
        consumer=FakeConsumer(), producer=FakeProducer(),
        deserializer=lambda raw, ctx: json.loads(raw.decode("utf-8")),
    )
    first._gate.load()
    first.process_message(FakeMessage(json.dumps(claim).encode("utf-8")))
    (sent,) = first._producer.produced
    assert sent["topic"] == KafkaConfig.TOPIC_CLAIMS_SCORED
    return FakeMessage(sent["value"], topic=sent["topic"])


def _scoring_consumer(producer=None, kill_switch=None) -> ScoringConsumer:
    gate = NCCIGate()
    gate.load()
    return ScoringConsumer(
        consumer=CommitConsumer(), producer=producer or FakeProducer(), gate=gate,
        scorer=StubScorer(), router=ActionRouter(kill_switch=kill_switch or KillSwitch()),
    )


def _published(consumer: ScoringConsumer) -> list[dict]:
    return [json.loads(p["value"]) for p in consumer._producer.produced]


def test_claim_travels_from_raw_topic_to_audit_record():
    second = _scoring_consumer()
    second.process_message(_scored_message(_over_limit_claim()))

    (event,) = _published(second)
    assert second._producer.produced[0]["topic"] == KafkaConfig.TOPIC_CLAIMS_ACTIONS
    assert event["CLAIM_ID"] == "e2e-1"
    assert event["ACTION_TAKEN"] == "escalate"  # risk 90 is above the escalation floor
    assert event["GOVERNING_RULE_CITED"] == "97"
    assert len(second._router.audit_log) == 1
    assert second._consumer.commits == 1


def test_unacknowledged_audit_record_is_never_committed():
    second = _scoring_consumer(producer=UnackedProducer())
    with pytest.raises(AuditWriteError):
        second.process_message(_scored_message(_over_limit_claim()))
    assert second._consumer.commits == 0


def test_redelivered_claim_is_not_scored_or_acted_on_twice():
    second = _scoring_consumer()
    message = _scored_message(_over_limit_claim())
    second.process_message(message)
    second.process_message(message)
    assert second._scorer.calls == 1
    assert len(_published(second)) == 1
    assert second._consumer.commits == 2


def test_active_kill_switch_forces_flag_on_the_stream():
    switch = KillSwitch()
    switch.activate("drift")
    second = _scoring_consumer(kill_switch=switch)
    second.process_message(_scored_message(_over_limit_claim()))
    (event,) = _published(second)
    assert event["ACTION_TAKEN"] == "flag"
    assert event["KILL_SWITCH_ACTIVE"] is True


def test_unreadable_message_is_dead_lettered_and_committed():
    second = _scoring_consumer()
    second.process_message(FakeMessage(b"not json", topic=KafkaConfig.TOPIC_CLAIMS_SCORED))
    assert second._producer.produced[0]["topic"] == KafkaConfig.TOPIC_DLQ
    assert second._consumer.commits == 1


def test_claim_with_decoded_datetime_still_reaches_claims_scored():
    """Avro logical types arrive as datetime; the consumer used to crash on them."""
    claim = _over_limit_claim()
    first = ClaimConsumer(
        consumer=FakeConsumer(), producer=FakeProducer(),
        deserializer=lambda raw, ctx: {**claim, "submitted_at": datetime.now(timezone.utc)},
    )
    first._gate.load()
    first.process_message(FakeMessage(b"avro"))
    (sent,) = first._producer.produced
    assert sent["topic"] == KafkaConfig.TOPIC_CLAIMS_SCORED
    assert "submitted_at" in json.loads(sent["value"])


def test_generator_producer_has_a_key_schema():
    """AvroProducer rejects the payer_id key without one, on the first message."""
    assert _build_producer()._key_schema is not None


def test_corrected_claim_with_the_same_id_is_processed_again():
    """Duplicates match on contents, not claim_id alone, in both consumers."""
    original = _over_limit_claim()
    corrected = {**original, "units": original["units"] + 1}
    first = ClaimConsumer(
        consumer=FakeConsumer(), producer=FakeProducer(),
        deserializer=lambda raw, ctx: json.loads(raw.decode("utf-8")),
    )
    first._gate.load()
    for claim in (original, original, corrected):
        first.process_message(FakeMessage(json.dumps(claim).encode("utf-8")))
    sent = first._producer.produced
    assert len(sent) == 2  # exact redelivery skipped, correction forwarded

    second = _scoring_consumer()
    for message in sent:
        second.process_message(FakeMessage(message["value"], topic=message["topic"]))
    assert second._scorer.calls == 2
    assert len(_published(second)) == 2
