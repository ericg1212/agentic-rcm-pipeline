# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Layer 3 — Action Router.

First match wins:

  1. Holdout           — control-arm claims skip action entirely
  2. Kill-switch       — when active, every claim is flagged
  3. Escalation gate   — risk_score >= ESCALATE_RISK_MIN, an unlikely prior
                         authorization, or a model "escalate"
  4. Auto-correct gate — off by default (AUTO_CORRECT_ENABLED). When on, all three
                         must hold: model recommends "auto_correct", confidence
                         >= AUTO_CORRECT_CONFIDENCE_MIN (0.92), and charge
                         <= AUTO_CORRECT_MAX_CHARGE ($500), on a claim whose only
                         problem is a missing modifier
  5. Flag              — everything else goes to a person

The model never clears a claim for submission. Claims reach it because a rule
could not settle them or because they broke one, and what would settle them is
the medical record, which the claim does not carry. A "pass" from the model is
not in its action list and is flagged if one ever arrives.

What the person gets: the model's guidance, risk and likely denial code in a
review draft and, when the only problem is a missing modifier, the proposed fix
with the rule that allows it.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from textwrap import dedent

import structlog

from src.action.audit import AuditRecord, AppendOnlyAuditLog
from src.action.corrections import CorrectionResult, attempt_modifier_correction
from src.action.kill_switch import KillSwitch
from src.config.settings import ActionConfig, PAConfig
from src.consumer.ncci_gate import GateDecision
from src.reasoning.scorer import ScoringResult

log = structlog.get_logger(__name__)

# Keeps a draft inside RAW.ACTION_LOG.ESCALATION_DRAFT, VARCHAR(4000)
DRAFT_GUIDANCE_MAX_CHARS = 2000
VALID_ACTIONS = frozenset(["pass", "auto_correct", "flag", "hold", "escalate"])


@dataclass
class ActionDecision:
    action_id: str
    claim_id: str
    score_id: str | None
    action_taken: str
    action_timestamp: datetime
    confidence: float | None
    risk_score: int | None
    governing_rule_cited: str | None
    correction_applied: dict | None
    escalation_draft: str | None
    reversible: bool
    kill_switch_active: bool
    corrected_claim: dict | None  # the modified claim if auto_correct, else None

    def to_audit_record(self) -> AuditRecord:
        return AuditRecord(
            action_id=self.action_id,
            claim_id=self.claim_id,
            score_id=self.score_id,
            action_taken=self.action_taken,
            action_timestamp=self.action_timestamp.isoformat(),
            confidence=self.confidence,
            risk_score=self.risk_score,
            governing_rule_cited=self.governing_rule_cited,
            correction_applied=self.correction_applied,
            escalation_draft=self.escalation_draft,
            reversible=self.reversible,
            kill_switch_active=self.kill_switch_active,
        )


class ActionRouter:
    """
    Routes each scored claim to the appropriate autonomous action.

    Construct once per process. Pass the shared KillSwitch and AppendOnlyAuditLog
    instances from the consumer so state is shared across all claims in a session.
    """

    def __init__(
        self,
        kill_switch: KillSwitch | None = None,
        audit_log: AppendOnlyAuditLog | None = None,
    ) -> None:
        self._kill_switch = kill_switch or KillSwitch()
        self._audit_log = audit_log or AppendOnlyAuditLog()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def route(
        self,
        claim: dict,
        scoring_result: ScoringResult,
        gate_decision: GateDecision,
    ) -> ActionDecision:
        """
        Route a scored claim to its action. Always appends to the audit log.
        Never raises — routing failures default to FLAG.
        """
        try:
            decision = self._decide(claim, scoring_result, gate_decision)
        except Exception as e:
            log.error("router_exception", claim_id=claim.get("claim_id"), error=str(e), exc_info=True)
            decision = self._flag_decision(
                claim, scoring_result,
                reason=f"router_exception:{type(e).__name__}",
                kill_switch_active=self._kill_switch.is_active,
            )

        self._audit_log.append(decision.to_audit_record())
        log.info(
            "action_routed",
            claim_id=decision.claim_id,
            action=decision.action_taken,
            risk_score=decision.risk_score,
            confidence=decision.confidence,
            kill_switch=decision.kill_switch_active,
        )
        return decision

    @property
    def kill_switch(self) -> KillSwitch:
        return self._kill_switch

    @property
    def audit_log(self) -> AppendOnlyAuditLog:
        return self._audit_log

    # ------------------------------------------------------------------
    # Decision logic
    # ------------------------------------------------------------------

    def _decide(
        self,
        claim: dict,
        score: ScoringResult,
        gate: GateDecision,
    ) -> ActionDecision:
        # 1. Holdout — bypass action entirely (control arm integrity)
        if claim.get("is_holdout"):
            return self._pass_decision(claim, score, reason="holdout_bypass")

        # 2. Kill-switch — force FLAG on everything
        if self._kill_switch.is_active:
            return self._flag_decision(
                claim, score,
                reason=f"kill_switch:{self._kill_switch.reason}",
                kill_switch_active=True,
            )

        # 3. Escalation gate — risk_score >= threshold → escalate regardless of action
        escalate_threshold = int(ActionConfig.ESCALATE_RISK_MIN * 100)
        if score.risk_score >= escalate_threshold:
            return self._escalate_decision(claim, score)

        # 3b. PA Pre-Check gate — escalate when PA required and approval unlikely
        #     CMS-0057-F governing rule (72hr urgent / 7-day standard turnaround, Jan 2027)
        if (
            score.pa_required is True
            and score.pa_approval_likelihood is not None
            and score.pa_approval_likelihood < PAConfig.PA_ESCALATE_THRESHOLD
        ):
            return self._escalate_decision(
                claim, score, reason="PA_APPROVAL_RISK", governing_rule="CMS-0057-F"
            )

        # 3c. The model asked for expert review: honor it below the risk floor too
        if score.recommended_action == "escalate":
            return self._escalate_decision(claim, score, reason="MODEL_ESCALATE")

        # 4. Auto-correct gate — opt-in, and all three conditions required
        correction = attempt_modifier_correction(claim, gate)
        if (
            correction is not None
            and ActionConfig.AUTO_CORRECT_ENABLED
            and score.recommended_action == "auto_correct"
            and score.confidence >= ActionConfig.AUTO_CORRECT_CONFIDENCE_MIN
            and float(claim.get("submitted_charge", 0)) <= ActionConfig.AUTO_CORRECT_MAX_CHARGE
        ):
            return self._auto_correct_decision(claim, score, correction)

        # 5. Flag — fail closed: nothing the model says submits a claim
        reason = "model_cannot_pass" if score.recommended_action == "pass" else "llm_flag"
        return self._flag_decision(claim, score, reason=reason, correction=correction)

    # ------------------------------------------------------------------
    # Decision builders
    # ------------------------------------------------------------------

    def _pass_decision(
        self, claim: dict, score: ScoringResult, reason: str
    ) -> ActionDecision:
        return ActionDecision(
            action_id=str(uuid.uuid4()),
            claim_id=claim.get("claim_id", ""),
            score_id=score.score_id,
            action_taken="pass",
            action_timestamp=datetime.now(timezone.utc),
            confidence=score.confidence,
            risk_score=score.risk_score,
            governing_rule_cited=None,
            correction_applied=None,
            escalation_draft=None,
            reversible=True,
            kill_switch_active=False,
            corrected_claim=None,
        )

    def _flag_decision(
        self,
        claim: dict,
        score: ScoringResult,
        reason: str,
        kill_switch_active: bool = False,
        correction: CorrectionResult | None = None,
    ) -> ActionDecision:
        return ActionDecision(
            action_id=str(uuid.uuid4()),
            claim_id=claim.get("claim_id", ""),
            score_id=score.score_id,
            action_taken="flag",
            action_timestamp=datetime.now(timezone.utc),
            confidence=score.confidence,
            risk_score=score.risk_score,
            # The model may name no denial code; the routing rule that fired still governs.
            governing_rule_cited=score.predicted_denial_code or f"ROUTER:{reason}",
            correction_applied=None,
            # No draft while the kill-switch is on (the model is not trusted) or after a router error
            escalation_draft=(
                None if kill_switch_active or reason.startswith("router_exception")
                else _build_review_draft(claim, score, "REVIEW", correction)
            ),
            reversible=True,
            kill_switch_active=kill_switch_active,
            corrected_claim=None,
        )

    def _auto_correct_decision(
        self, claim: dict, score: ScoringResult, correction
    ) -> ActionDecision:
        return ActionDecision(
            action_id=str(uuid.uuid4()),
            claim_id=claim.get("claim_id", ""),
            score_id=score.score_id,
            action_taken="auto_correct",
            action_timestamp=datetime.now(timezone.utc),
            confidence=score.confidence,
            risk_score=score.risk_score,
            governing_rule_cited=correction.governing_rule_cited,
            correction_applied={
                "correction_type": correction.correction_type,
                "field": correction.field_corrected,
                "before": correction.before_value,
                "after": correction.after_value,
            },
            escalation_draft=None,
            reversible=True,
            kill_switch_active=False,
            corrected_claim=correction.corrected_claim,
        )

    def _escalate_decision(
        self,
        claim: dict,
        score: ScoringResult,
        reason: str | None = None,
        governing_rule: str | None = None,
    ) -> ActionDecision:
        draft = _build_review_draft(claim, score, "ESCALATION")
        rule_cited = governing_rule or score.predicted_denial_code or f"ROUTER:{reason or 'ESCALATE'}"
        return ActionDecision(
            action_id=str(uuid.uuid4()),
            claim_id=claim.get("claim_id", ""),
            score_id=score.score_id,
            action_taken="escalate",
            action_timestamp=datetime.now(timezone.utc),
            confidence=score.confidence,
            risk_score=score.risk_score,
            governing_rule_cited=rule_cited,
            correction_applied=None,
            escalation_draft=draft,
            reversible=False,
            kill_switch_active=False,
            corrected_claim=None,
        )


# ------------------------------------------------------------------
# Review draft builder
# ------------------------------------------------------------------

def _build_review_draft(
    claim: dict,
    score: ScoringResult,
    kind: str,
    correction: CorrectionResult | None = None,
) -> str:
    """
    Build the plain-text draft a person reviews. kind is ESCALATION or REVIEW.
    The agent prepares the case and any proposed fix; the person decides.

    Layout: BILLING GUIDANCE first so billing staff see the action instruction without
    scrolling past technical scores. RISK ASSESSMENT follows for reviewer verification.
    """
    driving = ", ".join(score.driving_fields) if score.driving_fields else "unspecified"
    denial_code = score.predicted_denial_code or "unknown"
    guidance = score.rationale
    if len(guidance) > DRAFT_GUIDANCE_MAX_CHARS:
        guidance = guidance[:DRAFT_GUIDANCE_MAX_CHARS] + "... (full text in the scoring record)"
    proposal = "none"
    if correction is not None:
        added = ", ".join(m for m in correction.after_value if m not in correction.before_value)
        proposal = f"Add modifier {added}. NOT APPLIED. {correction.governing_rule_cited}."

    return dedent(f"""\
        {kind} DRAFT — Human Review Required
        ─────────────────────────────────────────
        Claim ID:        {claim.get("claim_id", "unknown")}
        Service Date:    {claim.get("service_date", "unknown")}
        Provider NPI:    {claim.get("provider_npi", "unknown")}
        Payer:           {claim.get("payer_id", "unknown")}
        Procedures:      {claim.get("procedure_codes", [])}
        Diagnoses:       {claim.get("diagnosis_codes", [])}
        Submitted:       ${claim.get("submitted_charge", "0.00")}

        BILLING GUIDANCE
        {guidance}

        RISK ASSESSMENT
        Risk Score:      {score.risk_score}/100
        Confidence:      {score.confidence:.0%}
        Predicted Code:  {denial_code}
        Driving Fields:  {driving}

        PROPOSED FIX
        {proposal}

        RECOMMENDED ACTION
        Review the billing guidance above and verify against clinical documentation.
        Approve or reject before submission. This draft was generated by the autonomous
        scoring agent and requires human sign-off before any submission or correction.
        ─────────────────────────────────────────
        Model: {score.model_id} | Prompt: {score.prompt_version} | Hash: {score.input_hash[:16]}…
    """)
