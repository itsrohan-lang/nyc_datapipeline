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
    from google.cloud import dataproc_v1

    log = b"token=supersecrettokenvalue\njava.lang.OutOfMemoryError: Java heap space"
    blob = SimpleNamespace(size=len(log), download_as_bytes=lambda start, end: log[start:end + 1])
    monkeypatch.setattr(tools, "_storage_client", lambda: SimpleNamespace(
        bucket=lambda name: SimpleNamespace(blob=lambda key: blob)
    ))

    job = SimpleNamespace(
        reference=SimpleNamespace(job_id="job-1"),
        status=SimpleNamespace(
            state=int(dataproc_v1.JobStatus.State.ERROR),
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
