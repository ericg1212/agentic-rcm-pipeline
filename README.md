# Cleared: Agentic RCM Prevention Pipeline

[![CI](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/ci.yml) [![CodeQL](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/codeql.yml/badge.svg)](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/codeql.yml) ![pytest](https://img.shields.io/badge/pytest-324%20passing-0072B2?style=flat-square&logo=pytest&logoColor=white) ![Cost per claim Claude gets](https://img.shields.io/badge/cost%2FClaude%20claim-1.5%C2%A2%20live-009E73?style=flat-square) ![Python](https://img.shields.io/badge/Python-3.13-E69F00?style=flat-square&logo=python&logoColor=white) ![Kafka](https://img.shields.io/badge/Kafka-KRaft-D55E00?style=flat-square&logo=apachekafka&logoColor=white) ![Rules gate](https://img.shields.io/badge/rules%20gate-p99%20%3C0.01%20ms-009E73?style=flat-square) ![Snowflake](https://img.shields.io/badge/Snowflake-warehouse-56B4E9?style=flat-square&logo=snowflake&logoColor=white) ![dbt](https://img.shields.io/badge/dbt-models-D55E00?style=flat-square&logo=dbt&logoColor=white) ![Dagster](https://img.shields.io/badge/Dagster-orchestration-CC79A7?style=flat-square)

### At a glance

| | |
|:--|:--|
| **Problem** | Claims get denied after submission, and rework is slow and costly. |
| **Result** | An NCCI-style rules gate resolves 87% of gated claims with no LLM call in a stress mix with 35% injected violations (96% at 10%); Claude tool-use takes the ambiguous and high-value claims that need judgment, at about 1.5¢/claim (measured live; 1.19¢ across all 300 test claims), with a 10% holdout arm built to measure lift. |
| **Stack** | Kafka (KRaft) · Python · Claude tool-use · Snowflake · dbt · Dagster |
| **Verify** | 324 tests · CI + CodeQL green · `make install && make test` |

**By [Eric B. Grynspan](https://www.linkedin.com/in/ericgrynspan/)** &nbsp;·&nbsp; [ericg1212.github.io](https://ericg1212.github.io/)

![Cleared results: 87% of claims resolved by rules with no AI call at a 35% violation stress mix; 1.5 cents on average per claim routed to Claude (1.19 cents across all 300 test claims); 324 automated tests; of every 100 claims, 65 pass the rules, 22 are caught by rules and 13 go to Claude](docs/cleared_panel.png)

## Architecture

> **End to end:** `claims.raw` → rules gate → `claims.scored` → LLM scorer → action router → audit record on `claims.actions` (`make consumer`, `make scorer`). A payer responder publishes adjudications (`make payer`); the outcome consumer compares arms, watches for drift and trips the shared kill switch (`make outcomes`); the loader rebuilds the warehouse and dbt models it (`make warehouse dbt-build`). Real 835 remittance files are not public, so the responder stands in for the payer with denial odds that ignore the study arm: it exercises the measurement path and is not evidence of payer behavior. Every model-scored claim gets an audit record; passes and low-value hard fails are handled by the gate.

```mermaid
%%{init: {"theme":"base","flowchart":{"curve":"basis","nodeSpacing":18,"rankSpacing":30,"wrappingWidth":360,"padding":8,"diagramPadding":6,"subGraphTitleMargin":{"top":6,"bottom":14}},"themeVariables":{"fontFamily":"Segoe UI, Helvetica, Arial, sans-serif","fontSize":"13px","textColor":"#E8EEF6","primaryTextColor":"#E8EEF6","lineColor":"#8FA3BF","edgeLabelBackground":"#16263D","clusterBkg":"#0F1B2D","clusterBorder":"#33475F","titleColor":"#E8EEF6"}}}%%
flowchart TB
    classDef src fill:#16263D,stroke:#56B4E9,stroke-width:2px,color:#E8EEF6
    classDef proc fill:#16263D,stroke:#009E73,stroke-width:2px,color:#E8EEF6
    classDef gate fill:#16263D,stroke:#E69F00,stroke-width:2px,color:#E8EEF6
    classDef hero fill:#E69F00,stroke:#E69F00,stroke-width:2px,color:#0F1B2D
    classDef out fill:#16263D,stroke:#D55E00,stroke-width:2px,color:#E8EEF6
    classDef orch fill:#16263D,stroke:#8FA3BF,stroke-width:1.5px,stroke-dasharray:4 3,color:#E8EEF6

    G["Claim generator<br/>35% injected violations"] --> K["Kafka · claims.raw"]
    K --> HO{{"10% holdout, by provider<br/>control arm to measure lift"}}
    K -->|bad schema| DLQ["Dead-letter topic<br/>raw bytes kept"]
    HO -->|other 90%| N["<b>Rules gate: 87% need no AI call</b><br/>procedure-pair + unit-limit edits<br/>p99 under 0.01 ms"]
    N -->|13% ambiguous or over $300| LLM["Claude tool-use<br/>6 tools, strict schemas<br/>1.5¢ per claim"]
    N -->|22% fail, $300 or less| RF["Flagged by rule<br/>no AI call"]
    LLM --> AR{{"Action router<br/>auto-correct needs all three:<br/>model recommends it<br/>confidence 0.92 or higher<br/>charge $500 or less"}}

    N -->|65% pass| CLR["Cleared to submit"]
    HO -->|holdout| CLR
    AR -->|pass or auto-correct| CLR
    AR -->|flag or escalate| HQ["Human review<br/>escalations arrive drafted"]
    RF & AR --> AUD["Kafka · claims.actions<br/>append-only audit trail"]

    AUD -.-> WH["Snowflake + dbt<br/>4 marts, 43 data tests"]
    K -.-> PAY["Payer responder<br/>answers every claim, both arms<br/>stands in for 835 remits"]
    PAY ----> FB{{"Lift by arm + drift monitor"}}
    FB -.->|drift trips the kill switch:<br/>flag-only mode| AR

    class G,K src
    class LLM,RF,DLQ,PAY,WH proc
    class HO,AR,FB gate
    class N hero
    class CLR,HQ,AUD out
```

### How it works

**Cleared stops claim denials before submission instead of explaining them afterward.** Claims stream through Kafka into a deterministic NCCI-style rules gate that resolves 87% of gated claims without a model call at a 35% injected violation rate, and 96% at 10% (reproduce with `python -m scripts.measure_gate_share`; rule check p99 under 0.01 ms). The model sees ambiguous modifier cases (~2%) and rule failures over $300 (~10%), and checks sample edit and coverage rules through tool calls. Every action — auto-correct, flag, or escalate — cites the governing rule in an audit log, and auto-correct must pass a 3-condition gate (model recommends auto-correct, model confidence ≥ 0.92, charge ≤ $500). Measured live on 300 claims: 1.19¢ per claim, p50 latency 11.6s, 0 schema violations. A 10% holdout control arm measures the lift. 324 tests, CI green.


## Cost of Intelligence

Live-measured on 300 claims against the production API path (claude-sonnet-5):

| Metric | Value |
|---|---|
| API cost per claim scored | **1.19¢** (mean, live — includes prompt-cache read/write accounting) |
| Latency | **p50 11.6s / p95 16.7s** (2–3 policy-lookup tool calls per claim) |
| Prompt cache hit rate | **100%** (1.95M tokens served from cache at 0.10× the input rate) |
| Fallback rate | **2.3%** (0 schema violations under strict tool use) |
| Assumed denial value (break-even input) | **$150** |
| API-cost break-even | **One prevented denial covers the API cost of ~12,600 scored claims** (assumed denial value $150 ÷ 1.19¢ per claim). Modeled, not realized: API cost only, on generated test claims. |
| LLM touch rate | **~12-15%** of claims: ambiguous cases plus high-value rule failures |

Every scored claim logs its token usage and cost — the numbers above come from the persisted results of the live validation run ([ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md)). The gate is the cost control: 87% of gated claims are resolved deterministically in the 35% stress mix, so model spend follows ambiguity and high-value failures.

---

## What's Built

**Streaming Ingestion & Deterministic Gate**
- Live stochastic claim generator weighted by a seed table modeled on 2024 Medicare procedure frequencies (the loader accepts the CMS file)
- NCCI-style procedure-pair and unit-limit gate resolves 87% of gated claims without a model call in a 35% violation stress mix; ambiguous cases and high-value failures go to the LLM
- Compacted `rules.control` topic for rule-edition changes; the sensor publishes to it (hot reload is on the roadmap)
- At-least-once delivery with in-process dedup on claim ID plus contents (not kept across restarts); poison messages dead-letter with their raw bytes and never wedge a partition
- 10% holdout arm randomized at the provider level — deterministic NPI ranking, stable across restarts and replays
- Warehouse: Snowflake RAW table definitions and an idempotent `MERGE` loader from the topics (`make warehouse-snowflake`); dbt builds 4 staging views and 4 marts with 43 data tests, run in CI on DuckDB

**LLM Scoring**
- 6-tool LLM loop (NCCI edit lookup, LCD policy, modifier check, payer history, payer rules, PA pre-check) with strict tool schemas, bounded retry, and a deterministic fallback
- `PayerRuleGraph` in-memory LCD/NCD cache loaded from the seed policy file: sub-10ms rule retrieval, with ingestion functions for CMS LCD and NCD refresh
- PA pre-check surfaces prior-auth risk (CARC CO-197) at point of scoring, governed by CMS-0057-F
- CARC enum enforced at the schema boundary — hallucinated denial codes rejected before scoring
- Noise-injection eval proves LLM lift live: 18/18 wrong-diagnosis claims that passed the deterministic gate (diagnosis-blind by design) were recovered by the live model via LCD policy lookup — 100% recovery, measured live
- LLM-as-Judge eval harness: 300 scoring outputs graded against a 5-criterion rubric by an independent judge (Haiku via Batch API) that sees deterministically fetched rule context, never the scorer's reasoning chain — 96% pass on rule application and on actionable guidance; the stricter all-five bar (60%) pinpoints CARC selection as the next improvement; judge validated at 94.4% agreement with a Sonnet spot-check sample ([ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md))
- dbt staging + `fct_claim_risk_scores` mart, keyed by holdout / intervention / deterministic cohort

**Action & Safety**
- Tiered router: holdout bypass → kill-switch → escalation gates (risk, prior auth, model request) → auto-correct gate → flag → pass
- Auto-correct requires all three: LLM-recommended + model confidence ≥ 0.92 + charge ≤ $500 — chosen to limit False Claims Act exposure
- `CalibrationMonitor` (Platt scaling + ECE) checks over- and under-confidence offline, and dbt publishes the calibration curve; routing keeps raw confidence until real labeled outcomes exist
- Scoring-result validation suite — score bounds, CARC membership, and action enum checks, with Great Expectations batch expectations and an inline fallback; unit-tested
- Append-only audit trail by design: every action cites its governing rule; every scored claim records model and prompt version; escalations carry the full LLM rationale for human sign-off
- Distributed kill-switch on a compacted control topic — activate anywhere, every replica degrades to flag-only within seconds

**Feedback & Measurement**
- `adjudications.outcomes` consumer closes the pre-submission → payer → outcome loop, every outcome keyed by arm; a payer responder feeds it
- Holdout lift calculator: intervention vs. control denial rates, absolute + relative lift, minimum-power guard before reporting
- Drift monitor: rolling 50-outcome window vs. an anchored 100-outcome baseline; the kill-switch fires only when the shift is both statistically significant (two-proportion z-test) and material (>20% relative)
- DBSCAN denial clustering surfaces recurring patterns that feed upstream prompt refinement
- Dagster: hourly warehouse asset job (load, then dbt build) and a self-healing sensor for denial-rate spikes that runs when new outcomes arrive, before human escalation
- Streamlit ops dashboard: shared kill-switch control, action distribution, lift and drift, read from the topics (demo mode available)

---

## Architecture Decisions (ADRs)

| Decision | Why | ADR |
|---|---|---|
| **Kafka over Kinesis / micro-batch** | Pre-submission interception needs event-time streaming with per-payer ordering; compacted topics support rule hot-swaps (consumer reload not yet built) | [ADR-001](docs/adrs/ADR-001-kafka-vs-alternatives.md) |
| **Generated claims over DE-SynPUF / Synthea** | No public dataset carries claim-level denial codes, so the generator composes claims from rule seeds and Medicare-modeled weights | [ADR-002](docs/adrs/ADR-002-data-ground-truth.md) |
| **Deterministic gate in front of the LLM** | Rules answer in under 0.01 ms (p99) and keep most claims off the model path; ambiguous and high-value claims go to it asynchronously over Kafka (p50 11.6s / p95 16.7s for 2–3 tool calls per claim) | [ADR-003](docs/adrs/ADR-003-latency-llm-gate.md) |
| **Confidence-gated autonomy: 3-condition gate** | Model recommendation, confidence floor and dollar ceiling limit False Claims Act exposure; every correction also cites its rule; Platt calibration is the planned next step | [ADR-004](docs/adrs/ADR-004-confidence-gated-autonomy.md) |
| **Feedback & measurement: drift windows + provider-level holdout** | 50-outcome windows catch real drift without noise; cluster randomization keeps the control arm uncontaminated | [ADR-005](docs/adrs/ADR-005-feedback-and-measurement.md) |
| **Payer rule intelligence: versioned table + cache, PA in the tool loop** | Versioned storage for the audit trail, in-memory serving for the hot path, one LLM call for one complete risk picture | [ADR-006](docs/adrs/ADR-006-payer-rule-intelligence.md) |
| **Delivery & control plane: at-least-once + compacted kill-switch topic** | A crash can replay a claim, so readers de-duplicate the audit topic; the single-lever guarantee survives horizontal scaling | [ADR-007](docs/adrs/ADR-007-delivery-and-control-plane.md) |
| **Live evaluation & LLM-as-Judge: measured numbers + independent rubric grading** | Every published metric is live-measured; the judge grades against ground-truth rule context, and the judge itself is validated by a stronger-model agreement sample | [ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md) |

---

## Stack

| Layer | Technology | Role |
|---|---|---|
| Streaming | Apache Kafka 3.8.0 (KRaft — no ZooKeeper) | Event-time claim interception, per-payer ordering; compacted control topics for kill-switch state (rule hot-swap planned) |
| LLM | Anthropic API (`claude-sonnet-5`) · tool-use · strict schemas · prompt caching | 6-tool scoring loop for ambiguous and high-value claims behind the deterministic gate |
| Warehouse | Snowflake (DuckDB for local and CI runs) | RAW → STAGING → MART: audit rows, outcomes, payer rules, scoring results |
| Transform | dbt | 4 staging views + 4 marts, 43 data tests, built in CI |
| Quality | Great Expectations (batch checks, inline fallback) | Scoring-result validation suite — score bounds, CARC membership, action enum |
| Dashboard | Streamlit | Ops panel — kill-switch control, action distribution, live lift, drift status |
| Infra | Docker Compose | Kafka KRaft + Schema Registry local stack |
| Language | Python 3.13 | Generator, consumers, tool loop, routers, monitors |

---

## Data Strategy

Every claim event is generated from seed tables in CMS formats — no PHI. The loaders accept the official files in place of the seeds.

| Element | Source |
|---|---|
| Claim substrate | Seed table of 20 procedure weights modeled on CMS 2024 Physician & Other Practitioners frequencies; seeded provider NPIs |
| Denial logic | Sample set of 22 procedure-pair and 13 unit-limit rules in CMS NCCI format (loader accepts the quarterly file) |
| Denial codes | X12/WPC CARC/RARC enum |
| Denial rate baseline | Not calibrated yet; CMS Transparency in Coverage PUF is the planned source |

The generator composes novel claim events from these seeds; every rule-based denial traces to a rule in the loaded set.

---

## Testing

```bash
make test        # 324 tests
```

324 tests spanning all four agent layers: perception (claim consumer, NCCI gate, DLQ), reasoning (LLM scorer, calibration, noise-injection eval), action (tiered router, kill-switch store, PA pre-check), and feedback (drift sensors, denial clustering, outcome handling) — plus the scoring-result validation suite, the payer rule graph, the live claim generator, and the Phase 3 live-eval harness (LLM-as-Judge batch judging).

---

## Project Structure

```
src/
├── generator/        # live stochastic claim generator + Kafka producer
├── consumer/         # claim consumer, NCCI gate, DLQ handling        (Perception)
├── reasoning/        # LLM scorer, tool loop, prompt versioning       (Reasoning)
├── action/           # tiered router, corrections, audit, kill-switch (Action)
├── feedback/         # outcomes, lift, drift, calibration, clustering (Feedback)
├── intelligence/     # payer rule graph + LCD/NCD ingestion
├── eval/             # noise-injection evaluation harness
├── validation/       # scoring-result validation suite (Great Expectations batch checks + inline fallback)
├── dagster_jobs/     # warehouse asset job, hourly schedule, self-healing sensor
├── schemas/          # Avro schemas (claims.raw)
└── config/           # typed settings
app/                  # Streamlit ops dashboard
dbt/                  # staging + mart models over the warehouse
docs/adrs/            # 8 architecture decision records
snowflake/            # RAW-layer table definitions
infra/                # Docker Compose (Kafka KRaft + Schema Registry)
tests/                # 324 tests
```

---

## Quickstart

```bash
make up          # Kafka + Schema Registry + UI (http://localhost:8080)
cp .env.example .env && make install
make producer    # start live claim generator
make consumer    # start NCCI gate consumer
make test        # 324 tests
```

Download real NCCI quarterly CSVs from CMS and place in `data/ncci/`. Seed files included for dev.

---

**Part of a three-project series:** [Cleared](https://github.com/ericg1212/agentic-rcm-pipeline) stops denials before submission · [Denied](https://github.com/ericg1212/healthcare-claims-pipeline) shows why claims get denied, from CMS data · [Trust but Verify](https://github.com/ericg1212/ai-healthcare-pipeline) governs the AI that touches the records.

> **License notice:** Source-available for review and evaluation only. Copyright © 2026 Eric Grynspan — all rights reserved. No use, copying, modification, redistribution, or inclusion in AI/ML training datasets without written permission. See [LICENSE](LICENSE).

## Author

**Eric B. Grynspan** — Data Engineer · Healthcare & Fintech

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Eric%20Grynspan-0A66C2?style=flat-square)](https://www.linkedin.com/in/ericgrynspan/)

---

**More from Eric B. Grynspan** · Healthcare: **Cleared** · [Denied](https://github.com/ericg1212/healthcare-claims-pipeline) · [Trust but Verify](https://github.com/ericg1212/ai-healthcare-pipeline) · Finance: [Sharpe Premium](https://github.com/ericg1212/sharpe-premium-pipeline) · [ericg1212.github.io](https://ericg1212.github.io/)
