from evals.triage_harness import (
    Finding,
    baseline_agent,
    load_fixtures,
    run_eval,
    score_fixture,
)


def test_fixtures_cover_known_and_unknown_failures():
    fixtures = load_fixtures()
    assert len(fixtures) >= 15
    assert {item["expected_category"] for item in fixtures} >= {
        "schema_drift", "bad_data", "resources", "permissions", "code_bug", "unknown"
    }
    assert all(item["job_status"] and item["driver_log"] for item in fixtures)


def test_harness_scores_grounded_evidence_and_abstention():
    fixtures = load_fixtures()
    result = run_eval(baseline_agent, fixtures)
    assert result["cases"] == len(fixtures)
    assert result["diagnosis_accuracy"] == 1.0
    assert result["evidence_grounding"] == 1.0
    assert result["abstention_accuracy"] == 1.0
    assert result["tokens_total"] == 0  # baseline is offline; live agents report token usage


def test_harness_penalizes_hallucinated_evidence_and_overconfidence():
    fixture = next(item for item in load_fixtures() if item["expected_category"] == "unknown")
    bad = Finding(category="resources", evidence=["CPUS_ALL_REGIONS"], safe_to_retry=True)
    score = score_fixture(fixture, bad)
    assert not score["diagnosis_correct"]
    assert not score["abstention_correct"]
    assert not score["evidence_grounded"]
