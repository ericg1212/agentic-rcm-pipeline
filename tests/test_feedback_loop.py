# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
The feedback loop end to end: claim -> payer responder -> adjudications.outcomes
-> adjudication consumer -> drift monitor -> kill-switch. Kafka is faked.
"""
from __future__ import annotations

import json

import pytest
from confluent_kafka import KafkaException

from src.action.kill_switch import KillSwitch
from src.action.kill_switch_store import KafkaKillSwitchStore
from src.config.settings import GateConfig, KafkaConfig
from src.consumer.dlq_consumer import DLQConsumer
from src.consumer.ncci_gate import NCCIGate, Route
from src.feedback.adjudication_consumer import AdjudicationConsumer
from src.feedback.payer_responder import PayerResponder, adjudicate
from src.generator.claim_generator import ClaimGenerator
from tests.test_claim_consumer import FakeConsumer, FakeMessage, FakeProducer


class CommitConsumer(FakeConsumer):
    def commit(self, message=None, asynchronous=False):
        self.commits += 1


class AckedProducer(FakeProducer):
    def flush(self, timeout=None):
        return 0


@pytest.fixture(scope="module")
def gate():
    g = NCCIGate()
    g.load()
    return g


def _claims(n):
    generator = ClaimGenerator(seed=7)
    # Claim IDs are random even with a seed, and outcomes are hashed from the ID,
    # so pin them to keep these tests repeatable.
    return [{**generator.generate_one().to_dict(), "claim_id": f"claim-{i:05d}"} for i in range(n)]


def _run_loop(gate, n, shift_after):
    producer = AckedProducer()
    payer = PayerResponder(
        consumer=CommitConsumer(), producer=producer, gate=gate, shift_after=shift_after,
        deserializer=lambda raw, ctx: json.loads(raw.decode("utf-8")),
    )
    for claim in _claims(n):
        payer.process_message(FakeMessage(json.dumps(claim, default=str).encode("utf-8")))

    switch = KillSwitch()
    feedback = AdjudicationConsumer(kill_switch=switch)
    for sent in producer.produced:
        assert sent["topic"] == KafkaConfig.TOPIC_ADJUDICATIONS
        feedback.handle(sent["value"])
    return feedback, switch


def test_stable_payer_leaves_the_kill_switch_off(gate):
    feedback, switch = _run_loop(gate, n=400, shift_after=0)
    assert len(feedback.outcome_store) == 400
    assert switch.is_active is False


def test_payer_rule_change_trips_the_kill_switch(gate):
    _, switch = _run_loop(gate, n=400, shift_after=200)
    assert switch.is_active is True


def test_every_arm_gets_outcomes_so_lift_can_be_compared(gate):
    feedback, _ = _run_loop(gate, n=600, shift_after=0)
    for arm in ("holdout", "intervention", "deterministic"):
        assert feedback.outcome_store.outcome_count(arm) > 0


def test_replayed_claim_gets_the_same_adjudication(gate):
    claim = _claims(1)[0]
    first, second = (adjudicate(claim, gate.evaluate(claim)) for _ in range(2))
    assert (first["outcome"], first["arm"]) == (second["outcome"], second["arm"])


def test_denial_odds_do_not_depend_on_the_arm(gate):
    claim = _claims(1)[0]
    decision = gate.evaluate(claim)
    outcomes = {adjudicate({**claim, "is_holdout": held}, decision)["outcome"] for held in (True, False)}
    assert len(outcomes) == 1


@pytest.mark.parametrize("charge,topic", [
    (GateConfig.HIGH_VALUE_CHARGE_USD + 1, KafkaConfig.TOPIC_CLAIMS_SCORED),
    (GateConfig.HIGH_VALUE_CHARGE_USD, KafkaConfig.TOPIC_CLAIMS_ACTIONS),
])
def test_dead_letter_retry_uses_the_same_dollar_cutoff_as_the_gate(charge, topic):
    class HardFail:
        route = Route.HARD_FAIL

    consumer = DLQConsumer.__new__(DLQConsumer)
    assert consumer._resolve_target({"submitted_charge": str(charge)}, HardFail()) == topic


def test_kill_switch_startup_retries_while_the_broker_warms_up():
    class WarmingConsumer:
        def __init__(self):
            self.tries = 0

        def get_watermark_offsets(self, partition, timeout=None):
            self.tries += 1
            if self.tries == 1:
                raise KafkaException("unknown partition")
            return 0, 0

    consumer = WarmingConsumer()
    KafkaKillSwitchStore(producer=object(), consumer=consumer)
    assert consumer.tries == 2
