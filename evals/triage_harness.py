"""Score a failure-triage agent against saved, labelled failures.

The agent under test is any callable ``(fixture: dict) -> Finding``.  The default
baseline is a keyword rule, so the harness can be validated offline before a live
Gemini-backed agent exists.  No cluster is created and no log is fetched over the
network: every fixture contains the exact artifacts the agent would see.
"""
from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

FIXTURES_PATH = Path(__file__).with_name("triage_fixtures.json")


@dataclass
class Finding:
    """Minimal shape shared with the Airflow agent's structured output."""

    category: str
    root_cause: str = ""
    evidence: list[str] = field(default_factory=list)
    proposed_fix: str = ""
    safe_to_retry: bool = False
    token_usage: dict[str, int] = field(default_factory=dict)


def load_fixtures(path: str | Path = FIXTURES_PATH) -> list[dict]:
    """Load labelled failure triage cases from JSON."""
    return json.loads(Path(path).read_text())


def _source_text(fixture: dict) -> str:
    """Serialize all fixture artifacts into one canonical corpus for grounding checks."""
    return "\n".join([
        json.dumps(fixture.get("job_status", {}), sort_keys=True),
        fixture.get("driver_log", ""),
        json.dumps(fixture.get("run_report", {}), sort_keys=True),
    ])


def score_fixture(fixture: dict, finding: Finding) -> dict:
    """Score one diagnosis for category match, strict substring grounding, abstention, and retry safety."""
    source = _source_text(fixture)
    evidence_text = "\n".join(finding.evidence)
    expected = fixture["expected_category"]

    expected_terms = fixture["evidence_terms"]
    grounded_terms = [term for term in expected_terms if term in source and term in evidence_text]
    # Require every cited snippet to appear verbatim in the source artifacts to penalize hallucinations.
    evidence_ok = len(grounded_terms) == len(expected_terms) and all(item in source for item in finding.evidence)
    if not expected_terms:
        evidence_ok = not finding.evidence
    tokens = finding.token_usage.get("total_tokens") or finding.token_usage.get("total")
    if not tokens:
        tokens = sum(
            value for key, value in finding.token_usage.items()
            if key in {"input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"}
        )
    return {
        "id": fixture["id"],
        "diagnosis_correct": finding.category == expected,
        "evidence_grounded": evidence_ok,
        "abstention_correct": finding.category == "unknown" if expected == "unknown" else finding.category != "unknown",
        "retry_correct": finding.safe_to_retry == fixture.get("expected_safe_to_retry", False),
        "tokens": tokens,
    }


def run_eval(agent: Callable[[dict], Finding], fixtures: list[dict] | None = None) -> dict:
    """Evaluate a triage callable across all fixtures and aggregate accuracy and token metrics."""
    fixtures = fixtures if fixtures is not None else load_fixtures()
    results = [score_fixture(fixture, agent(fixture)) for fixture in fixtures]
    count = len(results)

    def rate(key: str) -> float:
        return round(sum(bool(result[key]) for result in results) / count, 3) if count else 0.0

    tokens_total = sum(result["tokens"] for result in results)
    return {
        "cases": count,
        "diagnosis_accuracy": rate("diagnosis_correct"),
        "evidence_grounding": rate("evidence_grounded"),
        "abstention_accuracy": rate("abstention_correct"),
        "retry_accuracy": rate("retry_correct"),
        "tokens_total": tokens_total,
        "tokens_per_case": round(tokens_total / count, 1) if count else 0.0,
        "results": results,
    }


_KEYWORDS = {
    "schema_drift": ["cannot resolve", "AnalysisException"],
    "bad_data": ["keep ratio", "Silver filter", "fare_amount"],
    "resources": ["OutOfMemoryError", "Insufficient", "No space left on device", "execution timeout"],
    "permissions": ["Permission", "Caller does not have permission"],
    "code_bug": ["SyntaxError", "_SUCCESS", "ModuleNotFoundError", "NameError", "PicklingError"],
}


def baseline_agent(fixture: dict) -> Finding:
    """Deterministic keyword baseline. This is a floor, not the target agent."""
    source = _source_text(fixture)
    lines = source.splitlines()
    for category, terms in _KEYWORDS.items():
        matched = [line for line in lines if any(term in line for term in terms)]
        if not matched:
            continue
        evidence = matched[:3]
        return Finding(
            category=category,
            root_cause=f"Matched {category} keywords in saved artifacts.",
            evidence=evidence,
            proposed_fix="Inspect the matched log lines and report artifacts.",
            safe_to_retry=category == "resources" and "Insufficient" not in source,
        )
    return Finding(
        category="unknown",
        root_cause="Artifacts do not contain a reliable cause.",
        evidence=[],
        proposed_fix="Collect the full driver log and run report before deciding.",
        safe_to_retry=False,
    )


if __name__ == "__main__":
    print(json.dumps(run_eval(baseline_agent), indent=2))
