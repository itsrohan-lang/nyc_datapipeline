import json
from types import SimpleNamespace

from agents import tools


def _unwrap(text: str) -> dict:
    body = text.split("\n", 2)[2].rsplit("\n</untrusted_tool_output>", 1)[0]
    return json.loads(body)


def test_scrub_removes_secrets_and_private_details():
    message = (
        "api_key=somepasswordvalue\n"
        f"standalone AIza{'a' * 35}\n"
        "Bearer abcdefghijklmnopqrstuvwxyz reached user@example.com from 10.1.2.3"
    )
    result = tools.scrub(message)
    assert "AIzaSy" not in result
    assert "abcdefghijklmnopqrstuvwxyz" not in result
    assert "user@example.com" not in result
    assert "10.1.2.3" not in result
    assert "[REDACTED_GOOGLE_KEY]" in result
    assert "[REDACTED_EMAIL]" in result


def test_get_run_report_summarizes_without_raw_rows(monkeypatch):
    payload = {
        "status": "validated",
        "git_sha": "abc123",
        "counts": {"bronze_trips": 100, "silver_trips": 95},
        "counts_by_month": {"2025-01": 95},
        "silver_rejections": {"invalid_distance": 5},
        "source_columns": {"yellow_tripdata_2025-01.parquet": ["VendorID", "cbd_congestion_fee"]},
        "dataproc": {"jobs": {"medallion": "m1"}},
        "secret": "password=hunter2",
    }
    blob = SimpleNamespace(
        exists=lambda: True,
        download_as_text=lambda: json.dumps(payload),
    )
    monkeypatch.setattr(tools, "_storage_client", lambda: SimpleNamespace(
        bucket=lambda name: SimpleNamespace(blob=lambda key: blob)
    ))

    text = tools.get_run_report("scheduled__2025")
    parsed = _unwrap(text)
    assert text.startswith(tools.UNTRUSTED_OPEN)
    assert parsed["counts"] == {"bronze_trips": 100, "silver_trips": 95}
    assert parsed["source_columns"]["yellow_tripdata_2025-01.parquet"] == ["VendorID", "cbd_congestion_fee"]
    assert "secret" not in parsed
    assert "hunter2" not in text


def test_get_dataproc_job_log_reads_only_the_driver_tail(monkeypatch):
    log = b"token=supersecrettokenvalue\njava.lang.OutOfMemoryError: Java heap space"
    blob = SimpleNamespace(size=len(log), download_as_bytes=lambda start, end: log[start:end + 1])
    monkeypatch.setattr(tools, "_storage_client", lambda: SimpleNamespace(
        bucket=lambda name: SimpleNamespace(blob=lambda key: blob)
    ))

    job = SimpleNamespace(
        reference=SimpleNamespace(job_id="job-1"),
        status=SimpleNamespace(
            state=6,  # Dataproc JobStatus.State.ERROR
            details="Driver exited with code 1",
        ),
        driver_output_resource_uri="gs://logs/driveroutput.txt",
    )
    monkeypatch.setattr(tools, "_dataproc_client", lambda: SimpleNamespace(
        list_jobs=lambda request: [job]
    ))

    parsed = _unwrap(tools.get_dataproc_job_log("nyc-taxi-test"))
    summary = parsed["jobs"][0]
    assert summary["job_id"] == "job-1"
    assert summary["state"] == "ERROR"
    assert "OutOfMemoryError" in summary["driver_log_tail"]
    assert "supersecrettokenvalue" not in summary["driver_log_tail"]


def test_schema_drift_summary_flags_unknown_column(monkeypatch):
    known = sorted(tools.REQUIRED_TRIP_COLUMNS | tools.KNOWN_OPTIONAL_TRIP_COLUMNS)
    monkeypatch.setattr(tools, "_read_json_blob", lambda uri: {
        "_SUCCESS": [],
        "year=2025/month=01/part-00000": known + ["cbd_congestion_fee"],
    })

    summary = tools.schema_drift_summary("scheduled__2025")
    assert summary["has_drift"] is True
    assert summary["new_columns"] == ["cbd_congestion_fee"]
    assert summary["missing_columns"] == []
    assert "cbd_congestion_fee" in summary["new_columns_by_file"]["year=2025/month=01/part-00000"]
    assert tools.get_schema_drift("scheduled__2025").startswith(tools.UNTRUSTED_OPEN)


def test_schema_drift_summary_accepts_known_optional_columns(monkeypatch):
    known = sorted(tools.REQUIRED_TRIP_COLUMNS | tools.KNOWN_OPTIONAL_TRIP_COLUMNS)
    monkeypatch.setattr(tools, "_read_json_blob", lambda uri: {"file.parquet": known})

    assert tools.schema_drift_summary("r")["has_drift"] is False


def test_quality_summary_and_gate_use_report_metrics(monkeypatch):
    report = {
        "status": "validated",
        "git_sha": "abc123",
        "keep_ratio": 0.992,
        "counts": {"silver_trips": 99},
        "counts_by_month": {"2025-01": 99},
        "silver_rejections": {"invalid_distance": 1},
        "quality_metrics": {"gate": {"passed": True}, "checks": []},
    }
    monkeypatch.setattr(tools, "_read_json_blob", lambda uri: report)

    summary = tools.quality_summary("scheduled__2025")
    assert tools.quality_gate_ok(summary) is True
    assert summary["keep_ratio"] == 0.992
    assert summary["silver_rejections"] == {"invalid_distance": 1}
    parsed = _unwrap(tools.get_quality_metrics("scheduled__2025"))
    assert parsed["gate"]["passed"] is True
