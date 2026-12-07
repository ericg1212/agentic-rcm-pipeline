# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Layer 4 — Payer responder.

Real 835 remittance files are not public, so this stands in for the payer: it
reads every claim on claims.raw and publishes one adjudication to
adjudications.outcomes. That feeds the outcome store, the holdout comparison,
the drift monitor and the kill-switch.

Two properties matter:
  - Deterministic. The draw comes from a hash of the claim ID, so a replay
    publishes the same outcome and consumers can de-duplicate safely.
  - Arm-blind. The denial odds depend only on whether the claim breaks a rule,
    never on which arm it is in, so this feed cannot manufacture lift.

PAYER_SHIFT_AFTER simulates a payer changing its rules: after that many claims,
clean claims are denied far more often, which the drift monitor should catch.
"""
from __future__ import annotations

import hashlib
import json
import os
import signal
from datetime import datetime, timezone
from typing import Callable, Optional

import structlog
from confluent_kafka import Consumer, KafkaError, Message, Producer
from confluent_kafka.serialization import MessageField, SerializationContext

from src.config.settings import GateConfig, KafkaConfig
from src.consumer.ncci_gate import GateDecision, NCCIGate, Route

log = structlog.get_logger(__name__)

DENY_RATE_CLEAN = float(os.getenv("PAYER_DENY_RATE_CLEAN", "0.08"))
DENY_RATE_VIOLATION = float(os.getenv("PAYER_DENY_RATE_VIOLATION", "0.60"))
SHIFT_AFTER = int(os.getenv("PAYER_SHIFT_AFTER", "0"))  # 0 = rules never change
SHIFT_DENY_RATE_CLEAN = float(os.getenv("PAYER_SHIFT_DENY_RATE_CLEAN", "0.45"))
DEFAULT_DENIAL_CODE = "CO-16"


def arm_for(claim: dict, decision: GateDecision) -> str:
    """holdout = control; intervention = model-scored; deterministic = gate alone."""
    if claim.get("is_holdout"):
        return "holdout"
    charge = float(claim.get("submitted_charge", "0") or "0")
    if decision.route == Route.AMBIGUOUS or (
        decision.route == Route.HARD_FAIL and charge > GateConfig.HIGH_VALUE_CHARGE_USD
    ):
        return "intervention"
    return "deterministic"


def adjudicate(claim: dict, decision: GateDecision, seen: int = 0, shift_after: int = SHIFT_AFTER) -> dict:
    """Build the outcome message for one claim. `seen` is its position in the feed."""
    digest = hashlib.sha256(claim["claim_id"].encode("utf-8")).digest()
    draw = int.from_bytes(digest[:8], "big") / 2**64
    shifted = shift_after > 0 and seen >= shift_after
    clean_rate = SHIFT_DENY_RATE_CLEAN if shifted else DENY_RATE_CLEAN
    denied = draw < (DENY_RATE_VIOLATION if decision.violations else clean_rate)
    charge = float(claim.get("submitted_charge", "0") or "0")
    return {
        "claim_id": claim["claim_id"],
        "payer_id": claim.get("payer_id", ""),
        "adjudication_timestamp": datetime.now(timezone.utc).isoformat(),
        "outcome": "DENIED" if denied else "PAID",
        "denial_code": (decision.deterministic_carc or DEFAULT_DENIAL_CODE) if denied else None,
        "paid_amount": 0.0 if denied else charge,
        "adjustment_amount": charge if denied else 0.0,
        "arm": arm_for(claim, decision),
    }


class PayerResponder:
    """Dependencies are injectable for testing; defaults build real clients."""

    def __init__(
        self,
        consumer: Consumer | None = None,
        producer: Producer | None = None,
        deserializer: Optional[Callable] = None,
        gate: NCCIGate | None = None,
        shift_after: int = SHIFT_AFTER,
    ) -> None:
        if gate is None:
            gate = NCCIGate()
            gate.load()
        if deserializer is None:
            from src.consumer.claim_consumer import ClaimConsumer

            deserializer = ClaimConsumer._build_deserializer()
        self._gate = gate
        self._deserializer = deserializer
        self._consumer = consumer or Consumer({
            "bootstrap.servers": KafkaConfig.BOOTSTRAP_SERVERS,
            "group.id": f"{KafkaConfig.CONSUMER_GROUP_ID}-payer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        self._producer = producer or Producer({
            "bootstrap.servers": KafkaConfig.BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "acks": "all",
        })
        self._shift_after = shift_after
        self._seen = 0
        self._running = False

    def start(self) -> None:
        self._consumer.subscribe([KafkaConfig.TOPIC_CLAIMS_RAW])
        self._running = True
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)
        log.info("payer_responder_started", topic=KafkaConfig.TOPIC_CLAIMS_RAW)
        try:
            while self._running:
                msg = self._consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log.error("kafka_consumer_error", reason=msg.error().str())
                    continue
                self.process_message(msg)
        finally:
            self._consumer.close()

    def process_message(self, msg: Message) -> Optional[dict]:
        try:
            claim = self._deserializer(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
            outcome = adjudicate(claim, self._gate.evaluate(claim), self._seen, self._shift_after)
        except Exception as e:  # the gate consumer dead-letters bad claims; the payer just skips them
            log.warning("payer_skipped_claim", error=str(e))
            self._consumer.commit(message=msg, asynchronous=False)
            return None
        self._producer.produce(
            topic=KafkaConfig.TOPIC_ADJUDICATIONS,
            key=outcome["payer_id"],
            value=json.dumps(outcome).encode("utf-8"),
        )
        if self._producer.flush(KafkaConfig.PRODUCER_FLUSH_TIMEOUT_S):
            raise RuntimeError("outcome not acknowledged; offset left uncommitted")
        self._seen += 1
        self._consumer.commit(message=msg, asynchronous=False)
        return outcome

    def _shutdown(self, *_args) -> None:
        self._running = False


if __name__ == "__main__":
    PayerResponder().start()
