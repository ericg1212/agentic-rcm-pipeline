# Copyright (c) 2026 Eric Grynspan. All rights reserved.
from __future__ import annotations

import os
import sys
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# A log line must never stop a consumer: on consoles that cannot encode a
# character (Windows cp1252), replace it instead of raising.
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(errors="replace")

ROOT = Path(__file__).parent.parent.parent


class KafkaConfig:
    BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
    CONSUMER_GROUP_ID = os.getenv("CONSUMER_GROUP_ID", "rcm-prevention-v1")
    # Offsets are stored per-message after successful processing and committed
    # in batches — this bounds the replay window after a crash to one batch.
    COMMIT_BATCH_SIZE = int(os.getenv("COMMIT_BATCH_SIZE", "100"))
    PRODUCER_FLUSH_TIMEOUT_S = float(os.getenv("PRODUCER_FLUSH_TIMEOUT_S", "5.0"))

    # Topic names — single source of truth
    TOPIC_CLAIMS_RAW = "claims.raw"
    TOPIC_CLAIMS_SCORED = "claims.scored"
    TOPIC_CLAIMS_ACTIONS = "claims.actions"
    TOPIC_ADJUDICATIONS = "adjudications.outcomes"
    TOPIC_RULES_CONTROL = "rules.control"
    TOPIC_KILL_SWITCH = "control.kill-switch"  # compacted — distributed kill-switch state (ADR-007)
    TOPIC_DLQ = "claims.dlq"

    # Partition key: payer_id ensures per-payer ordering for rule application consistency
    PARTITION_KEY_FIELD = "payer_id"


class LLMConfig:
    MODEL = "claude-sonnet-5"
    # Sonnet 5's tokenizer produces ~30% more tokens than sonnet-4-6 for the
    # same text; 768 keeps headroom so the submit tool call never truncates.
    MAX_TOKENS = 768
    API_KEY = os.getenv("ANTHROPIC_API_KEY")
    # Audit tag for reproducibility log. claude-sonnet-5 has no dated snapshot
    # ID — the alias is the pinned identifier. Determinism comes from strict
    # tool schemas + CARC enum validation, not sampling params (removed on
    # Sonnet 5; non-default temperature returns 400).
    MODEL_VERSION_TAG = "claude-sonnet-5"
    # Per-million-token pricing for cost-per-claim analytics.
    # claude-sonnet-5 list price, checked against the API docs 2026-12-22.
    INPUT_COST_PER_MTOK = 2.0    # $/MTok, claude-sonnet-5
    OUTPUT_COST_PER_MTOK = 10.0  # $/MTok, claude-sonnet-5
    # Prompt-cache pricing multipliers on the input rate (5-min ephemeral TTL)
    CACHE_WRITE_MULT = 1.25
    CACHE_READ_MULT = 0.10
    # Bounded retry (SDK exponential backoff + jitter) on 429/5xx/timeouts
    # before the deterministic fallback fires. Availability over accuracy:
    # a transient rate-limit storm should not convert the reasoning layer
    # into the rules engine without a fight.
    MAX_RETRIES = int(os.getenv("LLM_MAX_RETRIES", "3"))
    TIMEOUT_S = float(os.getenv("LLM_TIMEOUT_S", "30.0"))


class SnowflakeConfig:
    ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
    USER = os.getenv("SNOWFLAKE_USER")
    PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
    DATABASE = os.getenv("SNOWFLAKE_DATABASE", "RCM_PREVENTION")
    WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
    SCHEMA_RAW = "RAW"
    SCHEMA_STAGING = "STAGING"
    SCHEMA_MART = "MART"


class GateConfig:
    # Minimum deterministic risk score to trigger LLM call (0–1 scale)
    LLM_RISK_THRESHOLD = float(os.getenv("LLM_RISK_THRESHOLD", "0.30"))
    # Fraction routed to control arm (no intervention)
    HOLDOUT_FRACTION = float(os.getenv("HOLDOUT_FRACTION", "0.10"))
    # Randomization unit for holdout assignment (ADR-005):
    #   "provider" — deterministic 10% sample of the provider roster (default);
    #                cluster randomization avoids within-provider contamination
    #   "claim"    — per-claim Bernoulli draw (legacy)
    HOLDOUT_UNIT = os.getenv("HOLDOUT_UNIT", "provider")
    # HARD_FAIL claims above this charge get LLM rationale enrichment;
    # below it a deterministic flag is sufficient (cost gate, ADR-003)
    HIGH_VALUE_CHARGE_USD = float(os.getenv("HIGH_VALUE_CHARGE_USD", "300.00"))


class ActionConfig:
    # Off by default: a missing modifier is proposed to a person, never applied.
    # The claim carries no chart note, so nothing here can show that the two
    # services were separate, and adding the modifier changes what gets paid.
    AUTO_CORRECT_ENABLED = os.getenv("AUTO_CORRECT_ENABLED", "false").lower() == "true"
    # LLM confidence floor for autonomous auto-correct
    AUTO_CORRECT_CONFIDENCE_MIN = float(os.getenv("AUTO_CORRECT_CONFIDENCE_MIN", "0.92"))
    # Dollar-value ceiling for autonomous auto-correct (claims above go to human queue)
    AUTO_CORRECT_MAX_CHARGE = float(os.getenv("AUTO_CORRECT_MAX_CHARGE", "500.00"))
    # Risk score floor that triggers escalation regardless of confidence
    ESCALATE_RISK_MIN = float(os.getenv("ESCALATE_RISK_MIN", "0.85"))


class GeneratorConfig:
    EVENTS_PER_SECOND = float(os.getenv("CLAIM_EVENTS_PER_SECOND", "10"))
    POISSON_LAMBDA = float(os.getenv("POISSON_LAMBDA", "10"))
    NCCI_EDIT_VERSION = os.getenv("NCCI_EDIT_VERSION", "2026Q3")
    # Fraction of generated claims that contain deliberate NCCI violations (for eval)
    DIRTY_CLAIM_FRACTION = float(os.getenv("DIRTY_CLAIM_FRACTION", "0.20"))


class DataConfig:
    NCCI_DIR = ROOT / "data" / "ncci"
    CARC_FILE = ROOT / "data" / "carc" / "carc_rarc_enum.json"
    PROVIDER_UTIL_DIR = ROOT / "data" / "provider_utilization"
    SEED_PTP_FILE = NCCI_DIR / "seed_ptp.csv"
    SEED_MUE_FILE = NCCI_DIR / "seed_mue.csv"


class DLQConfig:
    # Maximum retry attempts before a claim is quarantined
    MAX_RETRIES = int(os.getenv("DLQ_MAX_RETRIES", "3"))
    # Snowflake table for durable quarantine storage (production upgrade path)
    QUARANTINE_TABLE = os.getenv("DLQ_QUARANTINE_TABLE", "RAW.claim_quarantine")


class FeedbackConfig:
    # Baseline window size for drift detection (first N outcomes establish reference rate)
    DRIFT_BASELINE_WINDOW = int(os.getenv("DRIFT_BASELINE_WINDOW", "100"))
    # Rolling window size for drift comparison (most recent N outcomes)
    DRIFT_ROLLING_WINDOW = int(os.getenv("DRIFT_ROLLING_WINDOW", "50"))
    # Materiality floor on relative change (0.20 = 20%). NOT the trigger on its
    # own — the kill-switch fires only when a change is BOTH material and
    # statistically significant. See drift_monitor.py for why.
    DRIFT_THRESHOLD = float(os.getenv("DRIFT_THRESHOLD", "0.20"))
    # Significance level for the two-proportion z-test evidence gate. 0.01 not
    # 0.05: the check runs every 50 outcomes, so the multiple-comparison
    # surface is large and the kill-switch latches until manual review.
    DRIFT_ALPHA = float(os.getenv("DRIFT_ALPHA", "0.01"))


class IntelligenceConfig:
    # Ingestion cadence for rule graph refresh (for a planned scheduled job)
    NCD_REFRESH_DAYS = int(os.getenv("NCD_REFRESH_DAYS", "7"))    # NCDs: weekly
    LCD_REFRESH_DAYS = int(os.getenv("LCD_REFRESH_DAYS", "1"))    # LCDs: daily per MAC
    # Snowflake table for persisted rule graph
    PAYER_RULES_TABLE = os.getenv("PAYER_RULES_TABLE", "RAW.PAYER_RULES")
    # Seed files (fallback for offline/test mode)
    SEED_LCD_FILE = ROOT / "data" / "lcd" / "seed_lcd.json"
    MAC_JURISDICTION_FILE = ROOT / "data" / "mac_jurisdiction.json"
    PAYER_REGISTRY_FILE = ROOT / "data" / "payer_registry.json"


class PAConfig:
    # Escalate when PA approval likelihood is below this threshold
    PA_ESCALATE_THRESHOLD = float(os.getenv("PA_ESCALATE_THRESHOLD", "0.70"))
    # CMS-0057-F turnaround requirements (effective Jan 2027)
    PA_URGENT_HOURS = int(os.getenv("PA_URGENT_HOURS", "72"))
    PA_STANDARD_DAYS = int(os.getenv("PA_STANDARD_DAYS", "7"))


class CalibrationConfig:
    # ECE threshold that triggers Platt recalibration
    ECE_THRESHOLD = float(os.getenv("ECE_THRESHOLD", "0.05"))
    # ECE threshold above which a CALIBRATION_ALERT is emitted (FCA reckless disregard signal)
    FCA_ALERT_ECE = float(os.getenv("FCA_ALERT_ECE", "0.10"))
    # Mean confidence floor that — combined with ECE > FCA_ALERT_ECE — triggers alert
    FCA_ALERT_CONFIDENCE_FLOOR = float(os.getenv("FCA_ALERT_CONFIDENCE_FLOOR", "0.85"))
    # Minimum labeled outcomes before calibration runs (same guard as LiftCalculator)
    MIN_LABELED_OUTCOMES = int(os.getenv("CALIBRATION_MIN_OUTCOMES", "30"))
    # Number of decile bins for reliability diagram
    N_BINS = int(os.getenv("CALIBRATION_N_BINS", "10"))
    CALIBRATION_CHECKPOINTS_TABLE = os.getenv("CALIBRATION_CHECKPOINTS_TABLE", "RAW.CALIBRATION_CHECKPOINTS")


class ClusterConfig:
    # DBSCAN parameters for denial pattern clustering
    DBSCAN_EPS = float(os.getenv("CLUSTER_DBSCAN_EPS", "0.5"))
    DBSCAN_MIN_SAMPLES = int(os.getenv("CLUSTER_MIN_SAMPLES", "5"))
    # Minimum outcomes before clustering runs
    MIN_OUTCOMES = int(os.getenv("CLUSTER_MIN_OUTCOMES", "50"))
    DENIAL_CLUSTERS_TABLE = os.getenv("DENIAL_CLUSTERS_TABLE", "RAW.DENIAL_CLUSTERS")
