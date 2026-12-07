# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Kill-switch state distribution — compacted Kafka control topic.

See ADR-007.

The FCA "single lever" guarantee only holds if every consumer replica sees
the same switch state. v1 kept state in-process — true for one process,
false the moment the consumer scales horizontally. This module distributes
the state using the same pattern already proven for NCCI rule hot-swaps
(rules.control): a compacted Kafka topic holding exactly one current state
under a single key. Every replica polls the topic non-blocking on each
check and applies the latest state within seconds.

Why a compacted topic and not Redis or Snowflake:
  - Redis: correct primitive, but a new infra component for one boolean.
  - Snowflake: the analytical store is the wrong control plane — per-claim
    polling of a warehouse adds seconds of latency or a stale TTL cache.
  - Compacted topic: zero new infra, log-compacted to exactly the current
    state, replays to late-joining replicas automatically, and reuses the
    hot-swap pattern the pipeline already runs for rules.control.
"""
from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from typing import Protocol

import structlog

log = structlog.get_logger(__name__)

# Single compacted key — the topic holds exactly one current state
STATE_KEY = "kill-switch"

# Bound on messages drained per poll_latest call (compaction keeps the
# backlog near 1; the bound guards against an uncompacted burst)
_MAX_DRAIN = 100


class KillSwitchStore(Protocol):
    """Shared state store contract for distributed kill-switch state."""

    def publish(self, active: bool, reason: str | None) -> None: ...

    def poll_latest(self) -> dict | None: ...


def make_state(active: bool, reason: str | None) -> dict:
    return {
        "active": active,
        "reason": reason,
        "changed_at": datetime.now(timezone.utc).isoformat(),
    }


class InMemoryKillSwitchStore:
    """
    Process-local store. Sharing one instance across KillSwitch objects
    bridges them within a process; used as the test double for the Kafka store.
    """

    def __init__(self) -> None:
        self._state: dict | None = None

    def publish(self, active: bool, reason: str | None) -> None:
        self._state = make_state(active, reason)

    def poll_latest(self) -> dict | None:
        return self._state


class KafkaKillSwitchStore:
    """
    Compacted-topic-backed store (control.kill-switch).

    Each replica reads the single partition from the beginning with a unique
    group.id, so it converges on the current state without coordinating with
    peers. The constructor does not return until that state is loaded: a
    replica started after the switch tripped must not act before it knows.
    """

    LOAD_TIMEOUT_S = 10.0

    def __init__(self, producer=None, consumer=None) -> None:
        self._producer = producer or self._build_producer()
        self._consumer = consumer or self._build_consumer()
        self._pending: dict | None = self._load_current_state()

    def _load_current_state(self) -> dict | None:
        """Read to the end of the topic, or raise: unknown state is not "off"."""
        from confluent_kafka import KafkaException, TopicPartition

        from src.config.settings import KafkaConfig

        partition = TopicPartition(KafkaConfig.TOPIC_KILL_SWITCH, 0)
        deadline = time.monotonic() + self.LOAD_TIMEOUT_S
        while True:
            try:
                _, end = self._consumer.get_watermark_offsets(partition, timeout=self.LOAD_TIMEOUT_S)
                break
            except KafkaException as e:  # a broker that just started may not know the partition yet
                if time.monotonic() > deadline:
                    raise RuntimeError("kill-switch state not loaded; refusing to start") from e
                time.sleep(0.5)
        latest: dict | None = None
        while end > 0 and self._consumer.position([partition])[0].offset < end:
            if time.monotonic() > deadline:
                raise RuntimeError("kill-switch state not loaded; refusing to start")
            latest = self._decode(self._consumer.poll(0.2)) or latest
        return latest

    @staticmethod
    def _decode(msg) -> dict | None:
        if msg is None:
            return None
        if msg.error():
            log.warning("kill_switch_store_poll_error", error=msg.error().str())
            return None
        if msg.value() is None:
            return None
        try:
            return json.loads(msg.value().decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as e:
            log.warning("kill_switch_state_malformed", error=str(e))
            return None

    def publish(self, active: bool, reason: str | None) -> None:
        from src.config.settings import KafkaConfig

        state = make_state(active, reason)
        self._producer.produce(
            topic=KafkaConfig.TOPIC_KILL_SWITCH,
            key=STATE_KEY,
            value=json.dumps(state).encode("utf-8"),
        )
        if self._producer.flush(2.0):
            log.error("kill_switch_publish_unacknowledged", **state)
            return
        log.info("kill_switch_state_published", **state)

    def poll_latest(self) -> dict | None:
        latest, self._pending = self._pending, None
        for _ in range(_MAX_DRAIN):
            msg = self._consumer.poll(0)
            if msg is None:
                break
            latest = self._decode(msg) or latest
        return latest

    @staticmethod
    def _build_producer():
        from confluent_kafka import Producer

        from src.config.settings import KafkaConfig

        return Producer({
            "bootstrap.servers": KafkaConfig.BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "acks": "all",
        })

    @staticmethod
    def _build_consumer():
        from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

        from src.config.settings import KafkaConfig

        consumer = Consumer({
            "bootstrap.servers": KafkaConfig.BOOTSTRAP_SERVERS,
            # Unique group per replica; partitions are assigned directly below
            "group.id": f"kill-switch-{uuid.uuid4()}",
            "enable.auto.commit": False,
        })
        # assign, not subscribe: no rebalance delay before the first read
        consumer.assign([TopicPartition(KafkaConfig.TOPIC_KILL_SWITCH, 0, OFFSET_BEGINNING)])
        return consumer


def build_kill_switch():
    """
    Factory for production construction sites. The switch is shared through the
    compacted control topic by default; KILL_SWITCH_DISTRIBUTED=false keeps it
    in-process (tests, offline dev).
    """
    import os

    from src.action.kill_switch import KillSwitch

    if os.getenv("KILL_SWITCH_DISTRIBUTED", "true").lower() == "true":
        return KillSwitch(store=KafkaKillSwitchStore())
    return KillSwitch()
