# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""Read a topic from the beginning to its current end."""
from __future__ import annotations

import structlog

from src.config.settings import KafkaConfig

log = structlog.get_logger(__name__)


def read_topic(topic: str, decode, timeout_s: float = 10.0) -> list[dict]:
    """Read a topic from the beginning to its current end, without a consumer group commit."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

    consumer = Consumer({
        "bootstrap.servers": KafkaConfig.BOOTSTRAP_SERVERS,
        "group.id": f"{KafkaConfig.CONSUMER_GROUP_ID}-warehouse",
        "enable.auto.commit": False,
    })
    try:
        metadata = consumer.list_topics(topic, timeout=timeout_s).topics[topic]
        ends = {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout_s)[1]
                for p in metadata.partitions}
        open_partitions = {p for p, end in ends.items() if end > 0}
        consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in open_partitions])
        out: list[dict] = []
        idle = 0
        while open_partitions:
            msg = consumer.poll(1.0)
            if msg is None:
                idle += 1
                if idle >= timeout_s:
                    raise RuntimeError(f"{topic}: stopped before reaching the end; nothing was written")
                continue
            if msg.error():
                continue
            idle = 0
            try:
                out.append(decode(msg))
            except Exception as e:
                log.warning("warehouse_skipped_message", topic=topic, error=str(e))
            if msg.offset() >= ends[msg.partition()] - 1:
                open_partitions.discard(msg.partition())
        return out
    finally:
        consumer.close()
