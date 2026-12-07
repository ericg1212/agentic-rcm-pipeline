# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Layer 2/3 consumer: claims.scored -> LLM scorer -> action router -> claims.actions.

claim_consumer publishes the claims that need the model (ambiguous, or a
high-value hard fail). This process scores each one, routes it, and publishes
the audit record to claims.actions.

Delivery semantics:
  - at-least-once: the offset is committed only after the broker has
    acknowledged the audit record. No audit record, no commit.
  - commit per message: a replay costs a paid LLM call, so the replay window
    is one claim, not a batch.
  - an undeliverable audit record stops the process (AuditWriteError) rather
    than moving past an unrecorded action. Restart replays that claim.
  - a crash between acknowledgement and commit can repeat one claim, so
    readers of claims.actions de-duplicate on CLAIM_ID plus INPUT_HASH.

The gate is re-evaluated here instead of rebuilt from the message: it is a
pure function over the same rule files, and it also covers claims that the
DLQ retry path republishes without gate fields.
"""
from __future__ import annotations

import json
import signal

import structlog
from confluent_kafka import Consumer, KafkaError, Message, Producer

from src.action.kill_switch_store import build_kill_switch
from src.action.router import ActionDecision, ActionRouter
from src.config.settings import KafkaConfig
from src.consumer.claim_consumer import BoundedDeduplicator, dedup_key
from src.consumer.dlq_record import DLQRecord, FailureType
from src.consumer.ncci_gate import NCCIGate
from src.reasoning.scorer import ClaimScorer, ScoringResult

log = structlog.get_logger(__name__)

GROUP_ID = f"{KafkaConfig.CONSUMER_GROUP_ID}-scoring"
# A claim can take several model calls with retries; the default 5 minutes
# would let the broker evict a healthy consumer mid-claim.
MAX_POLL_INTERVAL_MS = 900_000


class AuditWriteError(RuntimeError):
    """The audit record was not acknowledged; the offset must not move."""


class ScoringConsumer:
    """Dependencies are injectable for testing; defaults build real clients."""

    def __init__(
        self,
        consumer: Consumer | None = None,
        producer: Producer | None = None,
        gate: NCCIGate | None = None,
        scorer: ClaimScorer | None = None,
        router: ActionRouter | None = None,
    ) -> None:
        if gate is None:
            gate = NCCIGate()
            gate.load()
        self._gate = gate
        self._scorer = scorer or ClaimScorer(gate)
        self._router = router or ActionRouter(kill_switch=build_kill_switch())
        self._consumer = consumer or self._build_consumer()
        self._producer = producer or self._build_producer()
        self._dedup = BoundedDeduplicator()
        self._running = False

    def start(self) -> None:
        self._consumer.subscribe([KafkaConfig.TOPIC_CLAIMS_SCORED])
        self._running = True
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)
        log.info("scoring_consumer_started", topic=KafkaConfig.TOPIC_CLAIMS_SCORED)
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

    def process_message(self, msg: Message) -> ActionDecision | None:
        claim: dict = {}
        try:
            claim = json.loads(msg.value().decode("utf-8"))
            claim_id = claim["claim_id"]
        except (AttributeError, KeyError, TypeError, ValueError) as e:
            self._dead_letter(FailureType.SCHEMA_VIOLATION, e, {})
            self._commit(msg)
            return None

        key = dedup_key(claim)
        if self._dedup.contains(key):
            log.debug("duplicate_skipped", claim_id=claim_id)
            self._commit(msg)
            return None

        try:
            gate_decision = self._gate.evaluate(claim)
            score = self._scorer.score(claim, gate_decision)
            decision = self._router.route(claim, score, gate_decision)
        except Exception as e:
            log.error("scoring_consumer_error", claim_id=claim_id, error=str(e), exc_info=True)
            self._dead_letter(FailureType.PROCESSING_ERROR, e, claim)
            self._commit(msg)
            return None

        self._publish(
            KafkaConfig.TOPIC_CLAIMS_ACTIONS,
            json.dumps(_audit_event(decision, score), default=str).encode("utf-8"),
            key=claim.get("payer_id", ""),
        )
        self._dedup.mark(key)
        self._commit(msg)
        return decision

    def _publish(self, topic: str, value: bytes, key: str = "") -> None:
        """Produce and block until the broker acknowledges, or raise."""
        errors: list[str] = []

        def _delivered(err, _msg) -> None:
            if err is not None:
                errors.append(err.str())

        self._producer.produce(topic=topic, key=key, value=value, on_delivery=_delivered)
        pending = self._producer.flush(KafkaConfig.PRODUCER_FLUSH_TIMEOUT_S)
        if errors or pending:
            raise AuditWriteError(f"{topic}: {errors or f'{pending} message(s) unacknowledged'}")

    def _dead_letter(self, failure: FailureType, error: Exception, claim: dict) -> None:
        record = DLQRecord(
            failure_type=failure,
            original_topic=KafkaConfig.TOPIC_CLAIMS_SCORED,
            error_message=str(error),
            payload=claim,
            claim_id=claim.get("claim_id", ""),
        )
        self._publish(KafkaConfig.TOPIC_DLQ, record.to_bytes())

    def _commit(self, msg: Message) -> None:
        self._consumer.commit(message=msg, asynchronous=False)

    def _shutdown(self, *_args) -> None:
        self._running = False

    @staticmethod
    def _build_consumer() -> Consumer:
        return Consumer({
            "bootstrap.servers": KafkaConfig.BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "max.poll.interval.ms": MAX_POLL_INTERVAL_MS,
        })

    @staticmethod
    def _build_producer() -> Producer:
        return Producer({
            "bootstrap.servers": KafkaConfig.BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "acks": "all",
        })


def _audit_event(decision: ActionDecision, score: ScoringResult) -> dict:
    """The audit record plus what is needed to reproduce the model's part."""
    return {
        **decision.to_audit_record().to_snowflake_row(),
        "MODEL_ID": score.model_id,
        "PROMPT_VERSION": score.prompt_version,
        "INPUT_HASH": score.input_hash,
        "USED_FALLBACK": score.used_fallback,
        "COST_USD": score.cost_usd,
        "CORRECTED_CLAIM": decision.corrected_claim,
        "SCORING": {
            "SCORED_AT": score.scored_at.isoformat(),
            "NCCI_EDIT_VERSION": score.ncci_edit_version,
            "RISK_SCORE": score.risk_score_norm,
            "CONFIDENCE": score.confidence,
            "PREDICTED_DENIAL_CODE": score.predicted_denial_code,
            "DRIVING_FIELDS": score.driving_fields,
            "RECOMMENDED_ACTION": score.recommended_action,
            "RATIONALE": score.rationale,
            "LATENCY_MS": score.latency_ms,
            "INPUT_TOKENS": score.input_tokens,
            "OUTPUT_TOKENS": score.output_tokens,
        },
    }


if __name__ == "__main__":
    ScoringConsumer().start()
