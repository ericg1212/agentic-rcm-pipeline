# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Load the pipeline's topics into a DuckDB warehouse that dbt builds on.

    python -m src.warehouse.load            # from the running Kafka topics
    python -m src.warehouse.load --sample   # no broker: claims run through the
                                            # real gate, model calls replaced by
                                            # the deterministic result

Two targets: Snowflake (--target snowflake, see snowflake_target.py) and DuckDB,
the default, so anyone can run the whole path for free.

Idempotency: every load rebuilds the RAW tables from the full topics, keeping
the latest row per key, so running it twice gives the same warehouse. GATE_DECISIONS
is recomputed from the claims, which is safe because the gate is deterministic.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd
import structlog

from src.config.settings import ROOT, GateConfig, KafkaConfig
from src.consumer.ncci_gate import NCCIGate, Route
from src.feedback.cluster_analyzer import DenialClusterAnalyzer
from src.feedback.payer_responder import adjudicate
from src.intelligence.ingestion import ingest_from_seed
from src.warehouse import snowflake_target
from src.warehouse.topics import read_topic

log = structlog.get_logger(__name__)

DEFAULT_DB = ROOT / "warehouse" / "rcm.duckdb"

# column -> DuckDB type. The keys also fix column order.
TABLES: dict[str, dict[str, str]] = {
    "CLAIM_EVENTS": {
        "CLAIM_ID": "VARCHAR", "EVENT_TIME": "TIMESTAMP", "SERVICE_DATE": "DATE", "PROVIDER_NPI": "VARCHAR",
        "PAYER_ID": "VARCHAR", "CLAIM_TYPE": "VARCHAR", "PLACE_OF_SERVICE": "VARCHAR",
        "PROCEDURE_CODES": "VARCHAR[]", "DIAGNOSIS_CODES": "VARCHAR[]", "MODIFIERS": "VARCHAR[]",
        "UNITS": "INTEGER", "SUBMITTED_CHARGE": "DECIMAL(10,2)", "NCCI_EDIT_VERSION": "VARCHAR",
        "IS_HOLDOUT": "BOOLEAN", "KAFKA_TOPIC": "VARCHAR", "KAFKA_PARTITION": "INTEGER",
        "KAFKA_OFFSET": "BIGINT", "LOADED_AT": "TIMESTAMP",
    },
    "GATE_DECISIONS": {
        "DECISION_ID": "VARCHAR", "CLAIM_ID": "VARCHAR", "EVALUATED_AT": "TIMESTAMP", "GATE_ROUTE": "VARCHAR",
        "RISK_SCORE": "DOUBLE", "VIOLATIONS": "VARCHAR", "DETERMINISTIC_CARC": "VARCHAR",
        "TARGET_TOPIC": "VARCHAR", "NCCI_EDIT_VERSION": "VARCHAR", "LOADED_AT": "TIMESTAMP",
    },
    "LLM_SCORING_RESULTS": {
        "SCORE_ID": "VARCHAR", "CLAIM_ID": "VARCHAR", "SCORED_AT": "TIMESTAMP", "MODEL_ID": "VARCHAR",
        "PROMPT_VERSION": "VARCHAR", "NCCI_EDIT_VERSION": "VARCHAR", "INPUT_HASH": "VARCHAR",
        "RISK_SCORE": "DOUBLE", "CONFIDENCE": "DOUBLE", "PREDICTED_DENIAL_CODE": "VARCHAR",
        "DRIVING_FIELDS": "VARCHAR[]", "RECOMMENDED_ACTION": "VARCHAR", "RATIONALE": "VARCHAR",
        "FULL_RESPONSE": "VARCHAR", "LATENCY_MS": "INTEGER", "INPUT_TOKENS": "INTEGER",
        "OUTPUT_TOKENS": "INTEGER", "LOADED_AT": "TIMESTAMP",
    },
    "ACTION_LOG": {
        "ACTION_ID": "VARCHAR", "CLAIM_ID": "VARCHAR", "SCORE_ID": "VARCHAR", "ACTION_TAKEN": "VARCHAR",
        "ACTION_TIMESTAMP": "TIMESTAMP", "CONFIDENCE": "DOUBLE", "RISK_SCORE": "DOUBLE",
        "GOVERNING_RULE_CITED": "VARCHAR", "CORRECTION_APPLIED": "VARCHAR", "ESCALATION_DRAFT": "VARCHAR",
        "REVERSIBLE": "BOOLEAN", "KILL_SWITCH_ACTIVE": "BOOLEAN", "LOADED_AT": "TIMESTAMP",
    },
    "ADJUDICATION_OUTCOMES": {
        "OUTCOME_ID": "VARCHAR", "CLAIM_ID": "VARCHAR", "PAYER_ID": "VARCHAR", "ADJUDICATED_AT": "TIMESTAMP",
        "PAYER_ADJUDICATION": "VARCHAR", "ACTUAL_DENIAL_CODE": "VARCHAR", "AMOUNT_PAID": "DECIMAL(10,2)",
        "AMOUNT_DENIED": "DECIMAL(10,2)", "ARM": "VARCHAR", "LOADED_AT": "TIMESTAMP",
    },
    "PAYER_RULES": {
        "RULE_ID": "VARCHAR", "SOURCE_TYPE": "VARCHAR", "CONTRACTOR_ID": "VARCHAR", "HCPCS_CODE": "VARCHAR",
        "ICD10_PREFIX": "VARCHAR", "COVERAGE_STATUS": "VARCHAR", "REQUIRES_PRIOR_AUTH": "BOOLEAN",
        "PA_CRITERIA": "VARCHAR", "TYPICAL_DENIAL_CODE": "VARCHAR", "EFFECTIVE_DATE": "DATE",
        "EXPIRATION_DATE": "DATE", "INGESTED_AT": "TIMESTAMP", "RAW_DOCUMENT_ID": "VARCHAR",
    },
    "DENIAL_CLUSTERS": {
        "CLUSTER_RECORD_ID": "VARCHAR", "CLUSTER_ID": "INTEGER", "CLAIM_ID": "VARCHAR", "DOMINANT_CARC": "VARCHAR",
        "PROCEDURE_GROUP": "VARCHAR", "PAYER_ID": "VARCHAR", "RISK_SCORE": "INTEGER", "ANALYZED_AT": "TIMESTAMP",
    },
}
RULE_IDENTITY = ("SOURCE_TYPE", "CONTRACTOR_ID", "HCPCS_CODE", "ICD10_PREFIX", "COVERAGE_STATUS", "EFFECTIVE_DATE")
KEYS = {
    "CLAIM_EVENTS": "CLAIM_ID", "GATE_DECISIONS": "CLAIM_ID", "LLM_SCORING_RESULTS": "CLAIM_ID",
    "ACTION_LOG": "ACTION_ID", "ADJUDICATION_OUTCOMES": "CLAIM_ID", "PAYER_RULES": "RULE_ID",
    "DENIAL_CLUSTERS": "CLUSTER_RECORD_ID",
}


def _id(*parts: str) -> str:
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:32]


def _timestamp(value) -> datetime | None:
    """Epoch milliseconds, ISO text or datetime -> naive UTC."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        value = datetime.fromtimestamp(value / 1000, tz=timezone.utc)
    elif isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value


def build_rows(claims: list[dict], actions: list[dict], outcomes: list[dict], gate: NCCIGate) -> dict[str, list[dict]]:
    """Turn topic payloads into RAW table rows. Pure: no broker, no database."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows: dict[str, list[dict]] = {name: [] for name in TABLES}
    by_claim: dict[str, tuple[dict, object]] = {}

    for claim in claims:
        claim_id = claim["claim_id"]
        decision = gate.evaluate(claim)
        by_claim[claim_id] = (claim, decision)
        service = claim.get("service_date")
        rows["CLAIM_EVENTS"].append({
            "CLAIM_ID": claim_id,
            "EVENT_TIME": _timestamp(claim.get("event_time")),
            "SERVICE_DATE": date.fromisoformat(service) if isinstance(service, str) else service,
            "PROVIDER_NPI": claim.get("provider_npi"),
            "PAYER_ID": claim.get("payer_id"),
            "CLAIM_TYPE": claim.get("claim_type"),
            "PLACE_OF_SERVICE": claim.get("place_of_service"),
            "PROCEDURE_CODES": claim.get("procedure_codes", []),
            "DIAGNOSIS_CODES": claim.get("diagnosis_codes", []),
            "MODIFIERS": claim.get("modifiers", []),
            "UNITS": claim.get("units"),
            "SUBMITTED_CHARGE": float(claim.get("submitted_charge") or 0),
            "NCCI_EDIT_VERSION": claim.get("ncci_edit_version", ""),
            "IS_HOLDOUT": bool(claim.get("is_holdout")),
            "KAFKA_TOPIC": KafkaConfig.TOPIC_CLAIMS_RAW,
            "LOADED_AT": now,
        })
        charge = float(claim.get("submitted_charge") or 0)
        if claim.get("is_holdout") or decision.route == Route.PASS:
            target = "clearinghouse"
        elif decision.route == Route.AMBIGUOUS or charge > GateConfig.HIGH_VALUE_CHARGE_USD:
            target = KafkaConfig.TOPIC_CLAIMS_SCORED
        else:
            target = KafkaConfig.TOPIC_CLAIMS_ACTIONS
        rows["GATE_DECISIONS"].append({
            "DECISION_ID": _id("gate", claim_id),
            "CLAIM_ID": claim_id,
            "EVALUATED_AT": _timestamp(claim.get("event_time")),
            "GATE_ROUTE": decision.route.value,
            "RISK_SCORE": decision.risk_score,
            "VIOLATIONS": json.dumps([v.to_dict() for v in decision.violations]),
            "DETERMINISTIC_CARC": decision.deterministic_carc,
            "TARGET_TOPIC": target,
            "NCCI_EDIT_VERSION": claim.get("ncci_edit_version", ""),
            "LOADED_AT": now,
        })

    for event in actions:
        if "ACTION_ID" in event:  # audit record for a model-scored claim
            risk = event.get("RISK_SCORE")
            rows["ACTION_LOG"].append({
                **event,
                # A replayed claim is audited twice; same claim and contents keep one row, the latest
                "ACTION_ID": _id("action", event["CLAIM_ID"], event.get("INPUT_HASH") or event["ACTION_ID"]),
                "ACTION_TIMESTAMP": _timestamp(event.get("ACTION_TIMESTAMP")),
                # The model scores 0-100 and the gate 0-1; the table holds 0-1
                "RISK_SCORE": None if risk is None else risk / 100,
                "LOADED_AT": now,
            })
            scoring = event.get("SCORING")
            if scoring:
                rows["LLM_SCORING_RESULTS"].append({
                    **scoring,
                    "CLAIM_ID": event["CLAIM_ID"],
                    "SCORE_ID": event.get("SCORE_ID"),
                    "MODEL_ID": event.get("MODEL_ID"),
                    "PROMPT_VERSION": event.get("PROMPT_VERSION"),
                    "INPUT_HASH": event.get("INPUT_HASH"),
                    "SCORED_AT": _timestamp(scoring.get("SCORED_AT")),
                    "RATIONALE": (scoring.get("RATIONALE") or "")[:2000],  # column limit; full text below
                    "FULL_RESPONSE": json.dumps(scoring, default=str),
                    "LOADED_AT": now,
                })
        elif "claim_id" in event:  # low-value hard fail flagged by the gate alone
            rows["ACTION_LOG"].append({
                "ACTION_ID": _id("gate-flag", event["claim_id"]),
                "CLAIM_ID": event["claim_id"],
                "ACTION_TAKEN": "flag",
                "ACTION_TIMESTAMP": _timestamp(event.get("event_time")),
                "RISK_SCORE": event.get("gate_risk_score"),
                "GOVERNING_RULE_CITED": event.get("deterministic_carc"),
                "REVERSIBLE": True,
                "KILL_SWITCH_ACTIVE": False,
                "LOADED_AT": now,
            })

    denied_for_clustering = []
    for outcome in outcomes:
        denied = outcome["outcome"] == "DENIED"
        rows["ADJUDICATION_OUTCOMES"].append({
            "OUTCOME_ID": _id("outcome", outcome["claim_id"]),
            "CLAIM_ID": outcome["claim_id"],
            "PAYER_ID": outcome.get("payer_id"),
            "ADJUDICATED_AT": _timestamp(outcome.get("adjudication_timestamp")),
            "PAYER_ADJUDICATION": {"PAID": "approved", "DENIED": "denied"}.get(outcome["outcome"], "partial"),
            "ACTUAL_DENIAL_CODE": outcome.get("denial_code"),
            "AMOUNT_PAID": outcome.get("paid_amount"),
            "AMOUNT_DENIED": outcome.get("adjustment_amount"),
            "ARM": outcome.get("arm"),
            "LOADED_AT": now,
        })
        if denied and outcome["claim_id"] in by_claim:
            claim, decision = by_claim[outcome["claim_id"]]
            denied_for_clustering.append({
                "claim_id": outcome["claim_id"],
                "payer_id": outcome.get("payer_id"),
                "denial_code": outcome.get("denial_code"),
                "procedure_code": (claim.get("procedure_codes") or [""])[0],
                "risk_score": int(decision.risk_score * 100),
            })

    rows["PAYER_RULES"] = [
        # Keyed on content, not the random ID, so a second load updates the rule instead of adding a copy
        {**r, "RULE_ID": _id("rule", *(str(r.get(c)) for c in RULE_IDENTITY)),
         "EFFECTIVE_DATE": date.fromisoformat(r["EFFECTIVE_DATE"]) if r.get("EFFECTIVE_DATE") else None,
         "INGESTED_AT": _timestamp(r.get("INGESTED_AT"))}
        for r in ingest_from_seed()
    ]
    records, _ = DenialClusterAnalyzer(denied_for_clustering).fit()
    rows["DENIAL_CLUSTERS"] = [
        {**row, "CLUSTER_RECORD_ID": _id("cluster", row["CLAIM_ID"]), "ANALYZED_AT": _timestamp(row["ANALYZED_AT"])}
        for row in (r.to_snowflake_row() for r in records)
    ]
    return rows


def write(rows: dict[str, list[dict]], db_path: Path = DEFAULT_DB) -> dict[str, int]:
    """Rebuild the RAW tables, keeping the latest row per key. Returns row counts."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    with duckdb.connect(str(db_path)) as con:
        con.execute("create schema if not exists raw")
        for table, columns in TABLES.items():
            latest = {r[KEYS[table]]: r for r in rows.get(table, [])}
            ddl = ", ".join(f"{name} {kind}" for name, kind in columns.items())
            con.execute(f"create or replace table raw.{table} ({ddl})")
            if latest:
                frame = pd.DataFrame(
                    [{name: r.get(name) for name in columns} for r in latest.values()],
                    columns=list(columns), dtype=object,
                )
                con.register("incoming", frame)
                con.execute(f"insert into raw.{table} select * from incoming")  # nosec B608 - fixed table names
                con.unregister("incoming")
            counts[table] = len(latest)
    return counts


def read_from_kafka() -> tuple[list[dict], list[dict], list[dict]]:
    from confluent_kafka.serialization import MessageField, SerializationContext

    from src.consumer.claim_consumer import ClaimConsumer

    avro = ClaimConsumer._build_deserializer()

    def decode_claim(msg):
        return avro(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))

    def decode_json(msg):
        return json.loads(msg.value().decode("utf-8"))

    return (
        read_topic(KafkaConfig.TOPIC_CLAIMS_RAW, decode_claim),
        read_topic(KafkaConfig.TOPIC_CLAIMS_ACTIONS, decode_json),
        read_topic(KafkaConfig.TOPIC_ADJUDICATIONS, decode_json),
    )


def sample_payloads(gate: NCCIGate, n: int = 600, seed: int = 42) -> tuple[list[dict], list[dict], list[dict]]:
    """Generate claims and run them through the same consumer code, with no broker or model."""
    from src.action.kill_switch import KillSwitch
    from src.action.router import ActionRouter
    from src.consumer.scoring_consumer import _audit_event
    from src.generator.claim_generator import ClaimGenerator
    from src.reasoning.scorer import ScoringResult

    generator = ClaimGenerator(seed=seed)
    router = ActionRouter(kill_switch=KillSwitch())
    claims, actions, outcomes = [], [], []
    for position in range(n):
        claim = generator.generate_one().to_dict()
        decision = gate.evaluate(claim)
        claims.append(claim)
        outcomes.append(adjudicate(claim, decision, position, shift_after=0))
        if claim.get("is_holdout") or decision.route == Route.PASS:
            continue
        charge = float(claim.get("submitted_charge") or 0)
        if decision.route == Route.HARD_FAIL and charge <= GateConfig.HIGH_VALUE_CHARGE_USD:
            actions.append({**claim, "gate_risk_score": decision.risk_score,
                            "deterministic_carc": decision.deterministic_carc})
            continue
        score = ScoringResult(
            score_id=_id("score", claim["claim_id"]), claim_id=claim["claim_id"],
            scored_at=datetime.now(timezone.utc), model_id="deterministic-sample", prompt_version="sample",
            ncci_edit_version=claim.get("ncci_edit_version", ""), input_hash=_id("in", claim["claim_id"]),
            risk_score=int(decision.risk_score * 100), risk_score_norm=decision.risk_score, confidence=0.5,
            predicted_denial_code=decision.deterministic_carc, driving_fields=["procedure_codes"],
            recommended_action="flag", rationale="Sample run: gate result only.", tool_calls=[], latency_ms=0,
            used_fallback=True,
        )
        actions.append(_audit_event(router.route(claim, score, decision), score))
    return claims, json.loads(json.dumps(actions, default=str)), outcomes


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--sample", action="store_true", help="build from generated claims, no Kafka")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--target", choices=["duckdb", "snowflake"], default="duckdb")
    args = parser.parse_args(argv)

    gate = NCCIGate()
    gate.load()
    claims, actions, outcomes = sample_payloads(gate) if args.sample else read_from_kafka()
    rows = build_rows(claims, actions, outcomes, gate)
    counts = snowflake_target.write(rows, TABLES, KEYS) if args.target == "snowflake" else write(rows, args.db)
    for table, count in counts.items():
        log.info("warehouse_loaded", table=table, rows=count)


if __name__ == "__main__":
    main()
