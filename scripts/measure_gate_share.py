"""
Reproduce the gate share quoted in the README: the fraction of generated claims
the rules resolve without a model call. Offline: no Kafka, no API key.

    python -m scripts.measure_gate_share --claims 100000 --seed 42
"""
import argparse
from types import SimpleNamespace

from src.config.settings import GeneratorConfig, KafkaConfig
from src.consumer.claim_consumer import ClaimConsumer
from src.consumer.ncci_gate import NCCIGate
from src.generator.claim_generator import ClaimGenerator


def measure(claims: int, seed: int, dirty_fraction: float) -> dict:
    generator = ClaimGenerator(seed=seed, dirty_fraction=dirty_fraction)
    gate = NCCIGate()
    gate.load()
    router = SimpleNamespace(_gate=gate)
    model_calls = evaluated = 0
    for _ in range(claims):
        claim = generator.generate_one().to_dict()
        if claim.get("is_holdout"):
            continue  # the control arm skips the gate, so it is not counted as resolved
        decision = ClaimConsumer._route(router, claim)
        evaluated += 1
        model_calls += decision.target_topic == KafkaConfig.TOPIC_CLAIMS_SCORED
    return {
        "claims_generated": claims,
        "claims_through_gate": evaluated,
        "injected_violation_rate": dirty_fraction,
        "model_call_share": round(model_calls / evaluated, 4),
        "resolved_by_rules_share": round(1 - model_calls / evaluated, 4),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--claims", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dirty-fraction", type=float, default=GeneratorConfig.DIRTY_CLAIM_FRACTION)
    args = parser.parse_args()
    print(measure(args.claims, args.seed, args.dirty_fraction))
