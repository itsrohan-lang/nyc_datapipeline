from types import SimpleNamespace

from evals.live_triage import DEFAULT_MODEL, LiveDiagnosis, build_prompt, live_agent_fn, run_live_eval


class _FakeAgent:
    def __init__(self):
        self.prompts = []

    def run_sync(self, prompt, output_type):
        assert output_type is LiveDiagnosis
        self.prompts.append(prompt)
        output = LiveDiagnosis(
            category="resources",
            root_cause="Driver ran out of heap memory.",
            evidence=["OutOfMemoryError: Java heap space"],
            proposed_fix="Increase driver memory or batch size.",
            safe_to_retry=True,
        )
        usage = SimpleNamespace(input_tokens=120, output_tokens=30, total_tokens=150)
        return SimpleNamespace(output=output, usage=usage)


def _fixture() -> dict:
    return {
        "id": "resources_driver_oom",
        "expected_category": "resources",
        "evidence_terms": ["OutOfMemoryError", "Java heap space"],
        "expected_safe_to_retry": True,
        "job_status": {"state": "ERROR", "status_detail": "password=hunter2"},
        "driver_log": "java.lang.OutOfMemoryError: Java heap space",
        "run_report": {},
    }


def test_live_eval_reports_token_usage_and_scrubs_prompt():
    agent = _FakeAgent()
    report = run_live_eval(agent, [_fixture()])

    assert report["cases"] == 1
    assert report["tokens_total"] == 150
    assert report["tokens_per_case"] == 150.0
    assert report["diagnosis_accuracy"] == 1.0
    assert report["evidence_grounding"] == 1.0
    assert "<untrusted_tool_output>" in agent.prompts[0]
    assert "password=hunter2" not in agent.prompts[0]
    assert "[REDACTED]" in agent.prompts[0]


def test_build_prompt_marks_artifacts_as_untrusted():
    prompt = build_prompt(_fixture())
    assert "untrusted data" in prompt.lower()
    assert "OutOfMemoryError" in prompt


def test_default_model_uses_vertex_gemini():
    assert DEFAULT_MODEL == "gemini-3.8-flash"


def test_live_agent_fn_retries_vertex_capacity_errors(monkeypatch):
    monkeypatch.setattr("evals.live_triage.time.sleep", lambda _delay: None)
    calls = []

    class FlakyAgent:
        def run_sync(self, prompt, output_type):
            calls.append(prompt)
            if len(calls) < 3:
                raise RuntimeError("403 PERMISSION_DENIED: eligible paid billing account")
            return SimpleNamespace(
                output={"category": "unknown", "evidence": [], "safe_to_retry": False},
                usage=SimpleNamespace(input_tokens=5, output_tokens=7),
            )

    finding = live_agent_fn(FlakyAgent())(_fixture())
    assert finding.category == "unknown"
    assert len(calls) == 3


def test_live_agent_fn_accepts_dict_output():
    class DictAgent:
        def run_sync(self, prompt, output_type):
            return SimpleNamespace(
                output={"category": "unknown", "evidence": [], "safe_to_retry": False},
                usage=SimpleNamespace(input_tokens=5, output_tokens=7),
            )

    finding = live_agent_fn(DictAgent())(_fixture())
    assert finding.category == "unknown"
    assert finding.token_usage == {"input_tokens": 5, "output_tokens": 7, "total_tokens": 12}
