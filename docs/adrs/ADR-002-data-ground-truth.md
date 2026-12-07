# ADR-002: Data Strategy — Real Distributions vs Public Row-Level Claims

**Status:** Accepted  
**Implementation status (2026-11-28):** the design below targets official CMS files. What runs today is hand-entered seeds (22 procedure-pair rules, 13 unit limits, 20 procedure weights, seeded NPIs). No CMS file is loaded and denial-rate calibration is not implemented.  
**Date:** 2026-06-14 (Plan Mode architecture session)  
**Decider:** Eric Grynspan

---

## Decision

Generate claim events from a seed table modeled on 2024 Medicare procedure frequencies (the loader accepts the CMS Medicare Physician & Other Practitioners file). Denial logic = NCCI-format procedure-pair and unit-limit rules (a sample set of 22 pairs and 13 unit limits; the loader accepts the CMS quarterly files). Denial codes = the X12 CARC/RARC enum. Payer outcomes come from a responder with fixed denial odds.

## Why

No public CMS dataset contains claim-level denial codes (CARC/RARC). Those live in the 835 remittance transaction, which is never released with beneficiary data. Obtaining real adjudicated claim rows requires a CMS Data Use Agreement (DUA) — weeks of lead time, institutional affiliation required, and any data obtained could never live in a public GitHub repo.

The resolution: **the rule format and code sets are the real ones; the claim rows are generated.** Every deterministic denial in the pipeline traces to a specific NCCI-format edit or coverage rule, so each decision can be explained and audited without protected health information.

## Rejected

| Alternative | Why rejected |
|---|---|
| **DE-SynPUF (2008–2010)** | Stale (ICD-9, not ICD-10-CM), statistically perturbed to prevent re-identification (distributions deliberately distorted), no NCCI/LCD coverage for that era's edit set — cannot be characterized as current utilization |
| **2023 CMS RIF test files** | Generated with Synthea — modeled patient trajectories rather than real utilization distributions, inheriting Synthea's known distributional artifacts. Conflicts with the requirement to control procedure mix and rule violations |
| **Real DUA-gated claim file** | Right answer for a production system; not feasible for a public repository (weeks of lead time, institutional affiliation required, and the data could never be committed or demonstrated publicly) |

