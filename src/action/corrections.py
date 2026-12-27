# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Layer 3 — Correction proposals.

One correction type: a missing NCCI bypass modifier. The rules gate reports it
as a PTP pair with modifier_indicator=1 and no bypass modifier on the claim.

What this can and cannot decide:
  - The rule table says a modifier is *allowed* on the pair. It does not say the
    services were separate. Only the medical record can show that, and the claim
    does not carry it.
  - Adding the modifier turns a bundled line into a payable one, so it is a
    billing decision, not a formatting fix.
So the router attaches the proposal to the review draft for a person to accept
or reject. It is applied without a person only when AUTO_CORRECT_ENABLED is set
and the three-condition gate passes (ADR-004).

Unit reductions are never proposed: they change the billed amount.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass

import structlog

from src.consumer.ncci_gate import GateDecision, ViolationType, is_visit_code

log = structlog.get_logger(__name__)

# 59 (Distinct Procedural Service) is the general bypass modifier; XE/XS/XP/XU are
# more specific versions a person may prefer. When one code of the pair is an
# office or hospital visit (E/M), the modifier for a separate visit is 25.
DISTINCT_SERVICE_MODIFIER = "59"
SEPARATE_VISIT_MODIFIER = "25"


@dataclass
class CorrectionResult:
    claim_id: str
    correction_type: str           # "add_missing_modifier" | future types
    field_corrected: str           # claim field that was modified
    before_value: object           # original value (for audit + reversibility)
    after_value: object            # corrected value
    governing_rule_cited: str      # exact NCCI/LCD rule applied
    corrected_claim: dict          # the modified claim dict


def attempt_modifier_correction(
    claim: dict,
    gate_decision: GateDecision,
) -> CorrectionResult | None:
    """
    Build the missing-modifier correction, or None when it does not apply.

    Applies only when every violation on the claim is a modifier_indicator=1
    pair with no bypass modifier, and one modifier answers all of them. A hard
    ban, a unit-limit breach or a modifier that is already there means None.
    The input claim is never changed.
    """
    violations = gate_decision.violations
    fixable = [
        v for v in violations
        if v.violation_type == ViolationType.PTP_NO_BYPASS and v.modifier_indicator == "1"
    ]
    if not violations or len(fixable) != len(violations):
        return None

    needed = {
        SEPARATE_VISIT_MODIFIER if is_visit_code(v.code) or is_visit_code(v.col2_code) else DISTINCT_SERVICE_MODIFIER
        for v in fixable
    }
    if len(needed) != 1:
        return None  # one claim-level modifier cannot answer two different pairs
    modifier = needed.pop()

    before = list(claim.get("modifiers", []))
    after = [*before, modifier]
    corrected = copy.deepcopy(claim)
    corrected["modifiers"] = after

    pairs = [f"{v.code}-{v.col2_code}" for v in fixable]
    log.info("correction_built", claim_id=claim.get("claim_id"), modifier=modifier, pairs=pairs)

    return CorrectionResult(
        claim_id=claim.get("claim_id", ""),
        correction_type="add_missing_modifier",
        field_corrected="modifiers",
        before_value=before,
        after_value=after,
        governing_rule_cited=(
            f"NCCI PTP edit {pairs[0]}, modifier_indicator=1: modifier {modifier} is allowed "
            f"only when the record documents a separate service"
        ),
        corrected_claim=corrected,
    )
