-- Copyright (c) 2026 Eric Grynspan. All rights reserved.
{{
  config(
    materialized = 'table',
    cluster_by = ['payer_id', 'service_date'],
    tags = ['mart', 'core']
  )
}}

/*
  Keystone mart table: joins every claim to its gate decision and LLM score.

  Claims that never reached the LLM (PASS, holdout) have NULL for all llm_* columns.
  final_risk_score is the LLM score when available, the gate score otherwise.
  final_action is what the pipeline did, read from the action log:
    - holdout claims are submitted untouched, so 'pass'
    - the routed action for every flagged, scored or escalated claim
    - the gate result for claims with no action row
  recommended_action keeps what the LLM asked for, which the router can overrule.

  Used by:
    - Streamlit hero row (clean claim rate: intervention vs holdout)
    - LLM trust charts (P/R/F1 vs rules, lift on dirty claims)
    - Operational charts (action breakdown, denial driver table)
*/

with claims as (
    select * from {{ ref('stg_claim_events') }}
),

gate as (
    select * from {{ ref('stg_gate_decisions') }}
),

scores as (
    select * from {{ ref('stg_llm_scoring_results') }}
),

-- Latest action per claim; a resubmitted claim can have more than one
actions as (
    select claim_id, action_taken
    from (
        select
            claim_id,
            action_taken,
            row_number() over (
                partition by claim_id
                order by action_timestamp desc, action_id
            )                                   as recency
        from {{ source('raw', 'ACTION_LOG') }}
    ) ranked
    where recency = 1
),

joined as (
    select
        c.claim_id,
        c.event_time,
        c.service_date,
        c.provider_npi,
        c.payer_id,
        c.claim_type,
        c.place_of_service,
        c.submitted_charge_usd,
        c.ncci_edit_version,
        c.is_holdout,

        -- Gate signals
        g.gate_route,
        g.risk_score                            as gate_risk_score,
        g.deterministic_carc,
        g.is_pass                               as gate_passed,
        g.requires_intervention                 as gate_flagged,

        -- LLM signals (null for claims that never reached the LLM)
        s.score_id,
        s.model_id,
        s.prompt_version,
        s.risk_score                            as llm_risk_score,
        s.confidence                            as llm_confidence,
        s.predicted_denial_code,
        s.driving_fields_str,
        s.recommended_action,
        s.rationale,
        s.latency_ms                            as llm_latency_ms,
        s.input_tokens,
        s.output_tokens,
        s.is_auto_correct,
        s.is_escalate,

        -- Derived: was this claim LLM-scored?
        s.score_id is not null                  as was_llm_scored,

        -- Final risk: LLM when available, gate score otherwise
        coalesce(s.risk_score, g.risk_score)    as final_risk_score,

        -- Final action: what the pipeline did, not what the LLM recommended
        case
            when c.is_holdout                   then 'pass'
            when a.action_taken is not null     then a.action_taken
            when g.gate_route = 'pass'          then 'pass'
            else                                     'flag'
        end                                     as final_action,

        -- Final denial code: LLM prediction when available, gate CARC otherwise
        coalesce(s.predicted_denial_code, g.deterministic_carc)
                                                as final_denial_code,

        -- Holdout / intervention flag for lift calculation
        -- is_holdout=true → control arm (no intervention)
        -- is_holdout=false + was_llm_scored=true → intervention arm
        case
            when c.is_holdout                       then 'holdout'
            when s.score_id is not null             then 'intervention'
            else                                         'deterministic'
        end                                     as cohort

    from claims c
    left join gate g
        on c.claim_id = g.claim_id
    left join scores s
        on c.claim_id = s.claim_id
    left join actions a
        on c.claim_id = a.claim_id
)

select * from joined
