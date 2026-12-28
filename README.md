# Cleared: Agentic RCM Prevention Pipeline

[![CI](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/ci.yml) [![CodeQL](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/codeql.yml/badge.svg)](https://github.com/ericg1212/agentic-rcm-pipeline/actions/workflows/codeql.yml) ![pytest](https://img.shields.io/badge/pytest-324%20passing-2E6A96?style=flat-square&logo=pytest&logoColor=white) ![Cost per claim sent to AI](https://img.shields.io/badge/cost%2FAI%20claim-1.5%C2%A2%20live-1E705C?style=flat-square) ![Python](https://img.shields.io/badge/Python-3.13-92631E?style=flat-square&logo=python&logoColor=white) ![Kafka](https://img.shields.io/badge/Kafka-KRaft-92631E?style=flat-square&logo=apachekafka&logoColor=white) ![Rules gate](https://img.shields.io/badge/rules%20gate-p99%20%3C0.01%20ms-1E705C?style=flat-square) ![Snowflake](https://img.shields.io/badge/Snowflake-warehouse-2E6A96?style=flat-square&logo=snowflake&logoColor=white) ![dbt](https://img.shields.io/badge/dbt-models-92631E?style=flat-square&logo=dbt&logoColor=white) ![Dagster](https://img.shields.io/badge/Dagster-orchestration-2E6A96?style=flat-square)

### At a glance

| | |
|:--|:--|
| **Problem** | Claims get denied after submission, and rework is slow and costly. |
| **Result** | An NCCI-style rules gate resolves 93% of gated claims with no LLM call at 20% injected errors (87% in a 35% stress mix); an AI model takes the ambiguous and high-value claims that need judgment, at about 1.5¢/claim (measured live in July 2026; 1.19¢ across all 300 test claims), with a 10% holdout arm built to measure lift (none claimed yet). |
| **Stack** | Kafka (KRaft) · Python · LLM tool-use · Snowflake · dbt · Dagster |
| **Verify** | 324 tests · CI + CodeQL green · `make install && make test` |

**By [Eric B. Grynspan](https://www.linkedin.com/in/ericgrynspan/)** &nbsp;·&nbsp; [ericg1212.github.io](https://ericg1212.github.io/)

![Cleared results: 93% of claims resolved by rules with no AI call at 20% injected errors; 1.5 cents on average per claim sent to AI (1.19 cents across all 300 test claims); 324 automated tests; of every 100 claims, 80 pass the rules, 13 are caught by rules and 7 go to AI](docs/cleared_panel.png)

## Architecture

> **End to end:** `claims.raw` → rules gate → `claims.scored` → LLM scorer → action router → audit record on `claims.actions` (`make consumer`, `make scorer`). A payer responder publishes adjudications (`make payer`); the outcome consumer compares arms, watches for drift and trips the shared kill switch (`make outcomes`); the loader rebuilds the warehouse and dbt models it (`make warehouse dbt-build`). Real 835 remittance files are not public, so the responder stands in for the payer with denial odds that ignore the study arm: it exercises the measurement path and is not evidence of payer behavior. Every model-scored claim gets an audit record; passes and low-value hard fails are handled by the gate.

```mermaid
%%{init: {"theme":"base","fontFamily":"Segoe UI, Helvetica, Arial, sans-serif","flowchart":{"curve":"linear","nodeSpacing":22,"rankSpacing":30,"padding":8,"diagramPadding":20,"wrappingWidth":300},"themeVariables":{"fontFamily":"Segoe UI, Helvetica, Arial, sans-serif","fontSize":"13px","textColor":"#E8EEF6","primaryTextColor":"#E8EEF6","lineColor":"#8FA3BF","edgeLabelBackground":"#16263D","clusterBkg":"#0F1B2D","clusterBorder":"#33475F","titleColor":"#E8EEF6"}}}%%
flowchart TB
    classDef src fill:#16263D,stroke:#4A8FC2,stroke-width:2px,color:#E8EEF6
    classDef proc fill:#16263D,stroke:#34997C,stroke-width:2px,color:#E8EEF6
    classDef gate fill:#16263D,stroke:#B9853A,stroke-width:2px,color:#E8EEF6
    classDef key fill:#92631E,stroke:#92631E,stroke-width:2px,color:#FFFFFF
    classDef out fill:#16263D,stroke:#B56B4C,stroke-width:2px,color:#E8EEF6
    classDef orch fill:#16263D,stroke:#8FA3BF,stroke-width:1.5px,stroke-dasharray:4 3,color:#E8EEF6
    G["Claim generator<br/>20% injected errors"] --> K[("Kafka<br/>claims.raw")]
    K -.-> DLQ["Dead letter queue<br/>&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;retry or quarantine&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&zwnj;"]
    K --> CON["&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Python consumer&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&zwnj;<br/>reads each claim"]
    K -.-> HO["10% holdout<br/>&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;to measure lift&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&zwnj;"]
    CON --> N["<b>Python rules gate</b><br/>&nbsp;&nbsp;&nbsp;&nbsp;93% need no AI call&nbsp;&nbsp;&nbsp;&nbsp;&zwnj;"]
    N --> P["<b>80% pass</b><br/>&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;cleared to submit&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&zwnj;"]
    N --> L["<b>7% need judgment</b><br/>AI drafts, person decides"]
    N --> X["&nbsp;&nbsp;&nbsp;&zwnj;<b>13% caught by rules</b>&nbsp;&nbsp;&nbsp;&zwnj;<br/>flagged, $300 or less"]
    P & L & X --> WH[("<b>dbt + Dagster</b><br/>every claim, decision and outcome")]
    class G,K src
    class DLQ,HO orch
    class N key
    class P,L,X out
    class WH,CON proc
```

### How it works

**Cleared is built to catch likely claim denials before submission instead of explaining them afterward.** It has been tested on generated claims, not real payer results. Claims stream through Kafka into a deterministic NCCI-style rules gate that resolves 93% of gated claims without a model call at a 20% injected error rate, 96% at 10% and 87% at a 35% stress mix (reproduce with `python -m scripts.measure_gate_share --dirty-fraction 0.20`; rule check p99 under 0.01 ms). The model sees ambiguous modifier cases (~1%) and rule failures over $300 (~6%), and checks sample edit and coverage rules through tool calls. The model never submits or changes a claim: it does the lookup and writes the review draft, and a person decides. Every model-scored action is written to an audit log with its reason. Measured live on 300 claims: 1.19¢ per claim, p50 latency 11.6s, 0 schema violations. A 10% holdout control arm is built to measure lift, but it currently covers only 2 generated providers, too few to support a result. 324 tests, CI green.


## Cost of Intelligence

Measured on 300 generated claims against the live API on July 15, 2026 (introductory model pricing; exact model in [ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md)). All 300 went to the model, including claims the rules gate would normally resolve:

| Metric | Value |
|---|---|
| API cost per claim scored | **1.19¢** (mean, live — includes prompt-cache read/write accounting) |
| Latency | **p50 11.6s / p95 16.7s** (2–3 policy-lookup tool calls per claim) |
| Prompt cache hit rate | **100%** (1.95M tokens served from cache at 0.10× the input rate) |
| Fallback rate | **2.3%** (7 of 300; 0 schema violations under strict tool use). A stricter check added July 20 rejects high-risk scores with no denial code; in a follow-up of 18 claims, 6 fell back to rules (33%). The 300-claim run has not been repeated since |
| Assumed denial value (break-even input) | **$150** |
| API-cost break-even | **One prevented denial covers the API cost of ~12,600 scored claims** (assumed denial value $150 ÷ 1.19¢ per claim). Modeled, not realized: API cost only, on generated test claims. |
| LLM touch rate | **~7%** of claims at 20% injected errors (~13% in the 35% stress mix): ambiguous cases plus high-value rule failures |

Every scored claim logs its token usage and cost — the numbers above come from the persisted results of the live validation run ([ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md)). The gate is the cost control: 93% of gated claims are resolved deterministically at 20% injected errors (87% in the 35% stress mix), so model spend follows ambiguity and high-value failures.

---

## What's Built

**Streaming Ingestion & Deterministic Gate**
- Live stochastic claim generator weighted by a seed table modeled on 2024 Medicare procedure frequencies (the loader accepts the CMS file)
- NCCI-style procedure-pair and unit-limit gate resolves 93% of gated claims without a model call at 20% injected errors (87% in a 35% stress mix); ambiguous cases and high-value failures go to the LLM
- Compacted `rules.control` topic for rule-edition changes; the sensor publishes to it (hot reload is on the roadmap)
- At-least-once delivery with in-process dedup on claim ID plus contents (not kept across restarts); poison messages dead-letter with their raw bytes and never wedge a partition
- 10% holdout arm randomized at the provider level — deterministic NPI ranking, stable across restarts and replays
- Warehouse: Snowflake RAW table definitions and an idempotent `MERGE` loader from the topics (`make warehouse-snowflake`); dbt builds 4 staging views and 4 marts with 43 data tests. CI builds them on DuckDB, not Snowflake

**LLM Scoring**
- 6-tool LLM loop (NCCI edit lookup, LCD policy, modifier check, payer history, payer rules, PA pre-check) with strict tool schemas, bounded retry, and a deterministic fallback
- `PayerRuleGraph` in-memory LCD/NCD cache loaded from the seed policy file: sub-10ms rule retrieval, with ingestion functions for CMS LCD and NCD refresh
- PA pre-check surfaces prior-auth risk (CARC CO-197) at point of scoring, governed by CMS-0057-F
- CARC enum enforced at the schema boundary — hallucinated denial codes rejected before scoring
- Noise-injection eval: the live model caught 18 of 18 planted wrong-diagnosis claims that the deterministic gate passes by design (it does not see diagnoses). A small planted test, after fixing two bad test cases (first run: 17 of 19)
- LLM-as-Judge eval harness: 300 scoring outputs graded against a 5-criterion rubric by an independent judge (Haiku via Batch API) that sees deterministically fetched rule context, never the scorer's reasoning chain — 96% pass on rule application and on actionable guidance, 75% on action consistency and 67% on denial-code choice; 60% pass all five. The judge agreed with a Sonnet spot-check 94.4% of the time (30 claims) ([ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md))
- dbt staging + `fct_claim_risk_scores` mart, keyed by holdout / intervention / deterministic cohort

**Action & Safety**
- Tiered router: holdout bypass → kill-switch → escalation gates (risk, prior auth, model request) → auto-correct gate (off by default) → flag
- Every flag and escalation carries a review draft: guidance, risk, likely denial code and, when the only problem is a missing modifier, the proposed fix with its rule
- Auto-correct is built but switched off, because the claim alone cannot prove a modifier is justified. Switched on, it requires all three: LLM-recommended + model confidence ≥ 0.92 + charge ≤ $500 — chosen to limit False Claims Act exposure
- `CalibrationMonitor` (Platt scaling + ECE) checks over- and under-confidence offline, and dbt publishes the calibration curve; routing keeps raw confidence until real labeled outcomes exist
- Scoring-result validation suite — score bounds, CARC membership, and action enum checks, with Great Expectations batch expectations and an inline fallback; unit-tested
- Append-only audit trail by design: every scored claim records model and prompt version, and its draft carries the LLM rationale for human sign-off
- Distributed kill-switch on a compacted control topic — activate anywhere, and every replica that reads the topic drops to flag-only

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
| **Confidence-gated autonomy: 3-condition gate** | Model recommendation, confidence floor and dollar ceiling limit False Claims Act exposure; built and switched off, so every fix is proposed to a person with its rule | [ADR-004](docs/adrs/ADR-004-confidence-gated-autonomy.md) |
| **Feedback & measurement: drift windows + provider-level holdout** | 50-outcome windows with a significance test limit false alarms; assigning whole providers limits spillover between arms (2 holdout providers today) | [ADR-005](docs/adrs/ADR-005-feedback-and-measurement.md) |
| **Payer rule intelligence: versioned table + cache, PA in the tool loop** | Versioned storage for the audit trail, in-memory serving for the hot path, one LLM call for one complete risk picture | [ADR-006](docs/adrs/ADR-006-payer-rule-intelligence.md) |
| **Delivery & control plane: at-least-once + compacted kill-switch topic** | A crash can replay a claim, so readers de-duplicate the audit topic; the single-lever guarantee survives horizontal scaling | [ADR-007](docs/adrs/ADR-007-delivery-and-control-plane.md) |
| **Live evaluation & LLM-as-Judge: measured numbers + independent rubric grading** | Model cost, latency and quality figures come from a live run; the judge grades against ground-truth rule context, and the judge itself is validated by a stronger-model agreement sample | [ADR-008](docs/adrs/ADR-008-live-evaluation-llm-judge.md) |

---

## Stack

| Layer | Technology | Role |
|---|---|---|
| Streaming | Apache Kafka 3.8.0 (KRaft — no ZooKeeper) | Event-time claim interception, per-payer ordering; compacted control topics for kill-switch state (rule hot-swap planned) |
| LLM | LLM API · tool-use · strict schemas · prompt caching | 6-tool scoring loop for ambiguous and high-value claims behind the deterministic gate |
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

**Part of a three-project series:** **Cleared** is built to catch likely denials before submission · [Denied](https://github.com/ericg1212/healthcare-claims-pipeline) shows why claims get denied, from CMS data · [Trust but Verify](https://github.com/ericg1212/ai-healthcare-pipeline) governs the AI that touches the records.

> **License notice:** Source-available for review and evaluation only. Copyright © 2026 Eric Grynspan — all rights reserved. No use, copying, modification, redistribution, or inclusion in AI/ML training datasets without written permission. See [LICENSE](LICENSE).

## Author

**Eric B. Grynspan** — Data Engineer · Healthcare & Fintech

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Eric%20Grynspan-0A66C2?style=flat-square)](https://www.linkedin.com/in/ericgrynspan/)

---

**More from Eric B. Grynspan** · Healthcare: **Cleared** · [Denied](https://github.com/ericg1212/healthcare-claims-pipeline) · [Trust but Verify](https://github.com/ericg1212/ai-healthcare-pipeline) · Finance: [Sharpe Premium](https://github.com/ericg1212/sharpe-premium-pipeline) · [ericg1212.github.io](https://ericg1212.github.io/)
