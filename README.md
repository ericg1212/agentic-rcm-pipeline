# Cleared: Agentic RCM Pre-Submission Prevention Pipeline

[![CI](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/ci.yml) [![CodeQL](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/codeql.yml/badge.svg)](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/codeql.yml) ![pytest](https://img.shields.io/badge/pytest-316%20passing-0A9EDC?style=flat-square&logo=pytest&logoColor=white) ![Cost per Claim](https://img.shields.io/badge/cost%2Fclaim-%240.012%20live-22c55e?style=flat-square) ![Python](https://img.shields.io/badge/Python-3.13-3B4656?style=flat-square) ![Kafka](https://img.shields.io/badge/Kafka-KRaft-3B4656?style=flat-square) ![Snowflake](https://img.shields.io/badge/Snowflake-loader-3B4656?style=flat-square) ![dbt](https://img.shields.io/badge/dbt-models-3B4656?style=flat-square) ![Dagster](https://img.shields.io/badge/Dagster-orchestration-3B4656?style=flat-square) ![License](https://img.shields.io/badge/License-all%20rights%20reserved-3B4656?style=flat-square)

### At a glance

| | |
|:--|:--|
| **Problem** | Claims get denied after submission, and rework is slow and costly. |
| **Result** | An NCCI-style rules gate clears ~85% of claims with no LLM call; Claude tool-use handles the rest at $0.0119/claim (measured live), with a 10% holdout arm built to measure lift. |
| **Stack** | Kafka (KRaft) · Python · Claude tool-use · Snowflake · dbt · Dagster |
| **Verify** | 316 tests · CI + CodeQL green · `make install && make test` |

**By [Eric B. Grynspan](https://www.linkedin.com/in/ericgrynspan/)** &nbsp;·&nbsp; [ericg1212.github.io](https://ericg1212.github.io/)

![Results at a glance](docs/cleared_results.png)

> **License notice:** Source-available for review and evaluation only. Copyright © 2026 Eric Grynspan — all rights reserved. No use, copying, modification, redistribution, or inclusion in AI/ML training datasets without written permission. See [LICENSE](LICENSE).

---

**Part of a three-project series:** [Cleared](https://github.com/ericg1212/agentic-rcm-pipeline) stops denials before submission · [Denied](https://github.com/ericg1212/healthcare-claims-pipeline) finds which past denials are fixable · [Trust but Verify](https://github.com/ericg1212/ai-healthcare-pipeline) governs the AI that touches the records.

---

**Cleared stops claim denials before submission instead of explaining them afterward.** Claims stream through Kafka into a deterministic NCCI-style rules gate that resolves 85-88% of generated claims without a model call (includes the 10% holdout; rule check p99 under 0.01 ms). The model sees ambiguous modifier cases (~2%) and rule failures over $300 (~10%), and checks sample edit and coverage rules through tool calls. Every action — auto-correct, flag, or escalate — cites the governing rule in an audit log, and auto-correct must pass a 3-condition gate (model recommends auto-correct, model confidence ≥ 0.92, charge ≤ $500). Measured live on 300 claims: $0.0119 per claim, p50 latency 11.6s, 0 schema violations. A 10% holdout control arm measures the lift. 316 tests, CI green.

---

## Architecture

> **End to end:** `claims.raw` → rules gate → `claims.scored` → LLM scorer → action router → audit record on `claims.actions` (`make consumer`, `make scorer`). A payer responder publishes adjudications (`make payer`); the outcome consumer compares arms, watches for drift and trips the shared kill switch (`make outcomes`); the loader rebuilds the warehouse and dbt models it (`make warehouse dbt-build`). Real 835 remittance files are not public, so the responder stands in for the payer with denial odds that ignore the study arm: it exercises the measurement path and is not evidence of payer behavior. Every model-scored claim gets an audit record; passes and low-value hard fails are handled by the gate.

```mermaid
%%{init: {"theme":"base","flowchart":{"curve":"basis","nodeSpacing":18,"rankSpacing":24,"padding":6,"diagramPadding":4},"themeVariables":{"fontFamily":"Segoe UI, Helvetica, Arial, sans-serif","fontSize":"13px","textColor":"#E8EEF6","primaryTextColor":"#E8EEF6","lineColor":"#8FA3BF","edgeLabelBackground":"#16263D","clusterBkg":"#0F1B2D","clusterBorder":"#33475F","titleColor":"#E8EEF6"}}}%%
flowchart TB
    classDef src fill:#16263D,stroke:#56B4E9,stroke-width:2px,color:#E8EEF6
    classDef proc fill:#16263D,stroke:#009E73,stroke-width:2px,color:#E8EEF6
    classDef ai fill:#16263D,stroke:#E69F00,stroke-width:2px,color:#E8EEF6
    classDef out fill:#16263D,stroke:#D55E00,stroke-width:2px,color:#E8EEF6
    classDef orch fill:#16263D,stroke:#8FA3BF,stroke-width:1.5px,stroke-dasharray:4 3,color:#E8EEF6
        G["Claim generator<br/>35% dirty mix"]
        K[("Kafka<br/>claims.raw")]
        N{"NCCI-style gate<br/>sub-ms rules"}
        DLQ["DLQ<br/>quarantine"]
        PRG[("Payer rules<br/>LCD / NCD")]
        SC[("claims.scored")]
        AC[("claims.actions")]
        AR{"Action router<br/>10% holdout"}
        CLR["Clearinghouse"]
        HQ["Human queue"]
        AUDIT[("Audit log<br/>rule cited")]
        PAY["Payer responder"]
        AO[("Outcomes<br/>835 / ERA")]
        FB["Drift monitor<br/>kill-switch"]
        CAL["Calibration<br/>offline"]
        WH[("Snowflake + dbt")]
    RC[("rules.control")]

    G --> K --> N
    N -->|clean| CLR
    N -->|ambiguous / high-value| SC
    N -->|hard fail| AC
    N -->|schema error| DLQ
    RC -.->|planned| N
    PRG --> SC
    SC -->|LLM tool-use| AC
    AC --> AR
    AR -->|pass / auto-correct| CLR
    AR -->|escalate| HQ
    AR -.-> AUDIT
    CLR & HQ -.-> PAY
    PAY --> AO --> FB
    FB -.->|drift breach| AR
    AO -.-> CAL
    CAL -.->|planned| AR
    AC & AO -.-> WH

    class G,K src
    class N,DLQ,RC proc
    class PRG,SC,AC ai
    class AR,CLR,HQ,AUDIT out
    class PAY,AO,FB,CAL,WH orch
```

![Cleared pipeline flow: ingest, rules gate, AI layer, act and audit](docs/pipeline_flow.png)

## Cost of Intelligence

Live-measured on 300 claims against the production API path (claude-sonnet-5):

| Metric | Value |
|---|---|
| API cost per claim scored | **$0.0119** (mean, live — includes prompt-cache read/write accounting) |
| Latency | **p50 11.6s / p95 16.7s** (2–3 policy-lookup tool calls per claim) |
| Prompt cache hit rate | **100%** (1.95M tokens served from cache at 0.10× the input rate) |
| Fallback rate | **2.3%** (0 schema violations under strict tool use) |
| Assumed denial value (break-even input) | **$150** |
| API-cost break-even | **One prevented denial covers the API cost of ~12,600 scored claims** (assumed denial value $150 ÷ $0.0119 per claim). Modeled, not realized: API cost only, on generated test claims. |
| LLM touch rate | **~12-15%** of claims: ambiguous cases plus high-value rule failures |

Every scored claim logs its token usage and cost — the numbers above come from the persisted results of the live validation run ([ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md)). The gate is the cost control: 85-88% of generated claims are resolved deterministically, so model spend follows ambiguity and high-value failures.

---

## What's Built

**Streaming Ingestion & Deterministic Gate**
- Live stochastic claim generator weighted by a seed table modeled on 2024 Medicare procedure frequencies (the loader accepts the CMS file)
- NCCI-style procedure-pair and unit-limit gate resolves 85-88% of generated claims without a model call; ambiguous cases and high-value failures go to the LLM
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
- LLM-as-Judge eval harness: 300 scoring outputs graded against a 5-criterion rubric by an independent judge (Haiku via Batch API) that sees deterministically fetched rule context, never the scorer's reasoning chain — 60% overall pass, with per-criterion rates localizing the gaps; judge validated at 94.4% agreement with a Sonnet spot-check sample ([ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md))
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
| **Deterministic gate in front of the LLM** | The gate resolves most claims sub-millisecond; ambiguity and high-value failures pay the LLM call — measured p50 11.6s / p95 16.7s (design target was ~300ms per call, missed because the agent loop makes 2–3 sequential tool calls per claim) | [ADR-003](docs/adrs/ADR-003-latency-llm-gate.md) |
| **Confidence-gated autonomy: 3-condition gate** | Model recommendation, confidence floor and dollar ceiling limit False Claims Act exposure; every correction also cites its rule; Platt calibration is the planned next step | [ADR-004](docs/adrs/ADR-004-confidence-gated-autonomy.md) |
| **Feedback & measurement: drift windows + provider-level holdout** | 50-outcome windows catch real drift without noise; cluster randomization keeps the control arm uncontaminated | [ADR-005](docs/adrs/ADR-005-feedback-and-measurement.md) |
| **Payer rule intelligence: versioned table + cache, PA in the tool loop** | Versioned storage for the audit trail, in-memory serving for the hot path, one LLM call for one complete risk picture | [ADR-006](docs/adrs/ADR-006-payer-rule-intelligence.md) |
| **Delivery & control plane: at-least-once + compacted kill-switch topic** | A crash can replay a claim, so readers de-duplicate the audit topic; the single-lever guarantee survives horizontal scaling | [ADR-007](docs/adrs/ADR-007-delivery-and-control-plane.md) |
| **Live evaluation & LLM-as-Judge: measured numbers + independent rubric grading** | Every published metric is live-measured; the judge grades against ground-truth rule context, and the judge itself is validated by a stronger-model agreement sample | [ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md) |

---

## Stack

[![Release](https://img.shields.io/github/v/release/ericg1212/agentic-rcm-pipeline?style=flat-square)](https://github.com/ericg1212/agentic-rcm-pipeline/releases) [![Kafka](https://img.shields.io/badge/Kafka-3.8.0%20KRaft-231F20?style=flat-square&logo=apache-kafka&logoColor=white)](https://kafka.apache.org/) ![LLM](https://img.shields.io/badge/LLM-tool--use-5A67D8?style=flat-square) [![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=flat-square&logo=snowflake&logoColor=white)](https://www.snowflake.com/) [![dbt](https://img.shields.io/badge/dbt-staging%20%2B%20mart-FF694B?style=flat-square)](https://www.getdbt.com/) [![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)](https://docs.docker.com/compose/) [![Python](https://img.shields.io/badge/Python-3.13-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/downloads/)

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
make test        # 316 tests
```

316 tests spanning all four agent layers: perception (claim consumer, NCCI gate, DLQ), reasoning (LLM scorer, calibration, noise-injection eval), action (tiered router, kill-switch store, PA pre-check), and feedback (drift sensors, denial clustering, outcome handling) — plus the scoring-result validation suite, the payer rule graph, the live claim generator, and the Phase 3 live-eval harness (LLM-as-Judge batch judging).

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
tests/                # 316 tests
```

---

## Quickstart

```bash
make up          # Kafka + Schema Registry + UI (http://localhost:8080)
cp .env.example .env && make install
make producer    # start live claim generator
make consumer    # start NCCI gate consumer
make test        # 316 tests
```

Download real NCCI quarterly CSVs from CMS and place in `data/ncci/`. Seed files included for dev.

---

## Author

**Eric B. Grynspan** — Data Engineer · Healthcare & Fintech

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Eric%20Grynspan-0A66C2?style=flat-square)](https://www.linkedin.com/in/ericgrynspan/)

---

**More from Eric B. Grynspan** · Healthcare: **Cleared** · [Denied](https://github.com/ericg1212/healthcare-claims-pipeline) · [Trust but Verify](https://github.com/ericg1212/ai-healthcare-pipeline) · Finance: [Sharpe Premium](https://github.com/ericg1212/sharpe-premium-pipeline) · [ericg1212.github.io](https://ericg1212.github.io/)
