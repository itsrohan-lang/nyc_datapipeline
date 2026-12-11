import os
from pathlib import Path

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.google")

os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "false")


def _load_bag():
    from airflow.models import DagBag

    folder = str(Path(__file__).parent.parent / "dags")
    try:  # Airflow 2
        return DagBag(dag_folder=folder, include_examples=False)
    except TypeError:  # Airflow 3 removed include_examples
        return DagBag(dag_folder=folder)


def _dag(bag):
    # bag.get_dag() touches the metadata DB; tests only need the parsed DAG.
    dag = bag.dags.get("nyc_taxi_dataproc")
    assert dag is not None
    return dag


def test_dag_loads_and_wiring():
    bag = _load_bag()
    assert not bag.import_errors, bag.import_errors
    dag = _dag(bag)
    assert dag is not None
    assert set(dag.task_ids) == {
        "download_new_months", "create_cluster", "run_medallion", "validate_output", "delete_cluster",
        "triage_failure", "check_schema_drift", "review_data_quality", "promote_gold", "done",
    }
    delete = dag.get_task("delete_cluster")
    assert "all_done" in str(delete.trigger_rule).lower()
    assert {"create_cluster", "run_medallion", "validate_output"} <= delete.upstream_task_ids
    triage = dag.get_task("triage_failure")
    assert "one_failed" in str(triage.trigger_rule).lower()
    assert {"create_cluster", "run_medallion", "validate_output"} <= triage.upstream_task_ids
    for task_id in ("triage_failure", "check_schema_drift", "review_data_quality"):
        agent = dag.get_task(task_id)
        if getattr(agent, "custom_operator_name", None) == "@task.agent":  # Airflow 3 + Common AI
            assert agent.enable_hitl_review is True
            assert agent.retries >= 5  # Vertex global capacity returns intermittent 403/429
            assert agent.retry_delay.total_seconds() == 30
    assert {"validate_output"} == dag.get_task("check_schema_drift").upstream_task_ids
    assert {"validate_output"} == dag.get_task("review_data_quality").upstream_task_ids
    promote = dag.get_task("promote_gold")
    assert {"download_new_months", "check_schema_drift", "review_data_quality"} == promote.upstream_task_ids
    assert {"validate_output", "delete_cluster", "promote_gold"} == dag.get_task("done").upstream_task_ids


def test_medallion_job_caps_spark_memory_on_single_node():
    bag = _load_bag()
    dag = _dag(bag)
    props = dag.get_task("run_medallion").job["pyspark_job"]["properties"]

    assert props["spark.driver.memory"] == "8g"
    assert props["spark.executor.memory"] == "18g"
    assert props["spark.executor.instances"] == "2"
    assert props["spark.dynamicAllocation.enabled"] == "false"


def test_validate_job_allows_for_full_dataset_counts():
    dag = _dag(_load_bag())
    timeout = dag.get_task("validate_output").execution_timeout
    assert timeout is not None and timeout.total_seconds() >= 2 * 60 * 60


def test_dataproc_job_ids_are_retry_safe():
    dag = _dag(_load_bag())
    medallion = dag.get_task("run_medallion").job
    validate = dag.get_task("validate_output").job

    assert medallion["reference"]["job_id"].endswith("-medallion-{{ task_instance.try_number }}")
    assert validate["reference"]["job_id"].endswith("-validate-{{ task_instance.try_number }}")
    assert any("xcom_pull(task_ids='run_medallion')" in arg for arg in validate["pyspark_job"]["args"])
    assert validate["pyspark_job"]["args"].count("--gold-stage") == 1


def test_delete_cluster_arg_is_templated():
    bag = _load_bag()
    dag = _dag(bag)
    cleanup = dag.get_task("delete_cluster")

    assert cleanup.op_args == (dag.get_task("create_cluster").cluster_name,)
    assert "op_args" in cleanup.template_fields  # Airflow renders this at runtime
    cleanup.render_template_fields({"run_id": "hitl_full_20261129c"})
    assert cleanup.op_args == ("nyc-taxi-hitl-full-20261129c",)


def test_copy_staged_gold_replaces_live_tables_and_marks_complete():
    from dags import nyc_taxi_dataproc_dag as mod

    class Blob:
        def __init__(self, name):
            self.name = name
            self.deleted = False

        def delete(self):
            self.deleted = True

    class Marker:
        def __init__(self, bucket, name):
            self.bucket = bucket
            self.name = name

        def upload_from_string(self, body):
            self.bucket.markers.append(self.name)

    class FakeBucket:
        def __init__(self):
            self.copied = []
            self.markers = []

        def copy_blob(self, blob, destination, name):
            self.copied.append(name)

        def blob(self, name):
            return Marker(self, name)

    class FakeClient:
        def __init__(self, blobs):
            self.blobs = blobs

        def list_blobs(self, bucket, prefix=None):
            return [b for b in self.blobs if b.name.startswith(prefix or "")]

    staged = [
        Blob("medallion/gold/gld_dim_taxi_zones_stage/part-0.parquet"),
        Blob("medallion/gold/gld_dim_taxi_zones_stage/_SUCCESS"),
        Blob("medallion/gold/gld_fact_trips_stage/pickup_date=2025-01-01/part-0.parquet"),
    ]
    old = [
        Blob("medallion/gold/gld_dim_taxi_zones/old.parquet"),
        Blob("medallion/gold/gld_fact_trips/old.parquet"),
    ]
    bucket = FakeBucket()
    mod.copy_staged_gold(FakeClient(staged + old), bucket, "medallion")

    assert all(blob.deleted for blob in old)
    assert bucket.copied == [
        "medallion/gold/gld_dim_taxi_zones/part-0.parquet",
        "medallion/gold/gld_fact_trips/pickup_date=2025-01-01/part-0.parquet",
    ]
    assert bucket.markers == [
        "medallion/gold/gld_dim_taxi_zones/_SUCCESS",
        "medallion/gold/gld_fact_trips/_SUCCESS",
    ]


@pytest.mark.parametrize(("promoted_months", "should_run"), [(("07", "08"), True), (("07", "08", "09"), False)])
def test_skip_only_when_every_raw_file_was_promoted(promoted_months, should_run):
    """A leftover live Gold marker must not hide a month whose run failed."""
    import json
    from types import SimpleNamespace
    from unittest.mock import patch

    try:
        from airflow.sdk.exceptions import AirflowSkipException
    except ImportError:
        from airflow.exceptions import AirflowSkipException

    download = _dag(_load_bag()).get_task("download_new_months").python_callable
    names = [f"yellow_tripdata_2026-{m}.parquet" for m in ("07", "08", "09")]
    with patch("google.cloud.storage.Client") as client:
        client.return_value.list_blobs.return_value = [SimpleNamespace(name=f"raw/{n}") for n in names]
        blob = client.return_value.bucket.return_value.blob.return_value
        blob.exists.return_value = True
        blob.download_as_text.return_value = json.dumps([f"yellow_tripdata_2026-{m}.parquet" for m in promoted_months])
        params = {"month": "2026-09", "force_rebuild": False}
        if should_run:
            assert download(params=params) == names
        else:
            with pytest.raises(AirflowSkipException):
                download(params=params)


def test_rag_dag_loads_and_wiring():
    bag = _load_bag()
    assert not bag.import_errors, bag.import_errors
    rag_dag = bag.dags.get("nyc_taxi_gold_rag")
    assert rag_dag is not None
    assert set(rag_dag.task_ids) == {
        "verify_gold_promoted",
        "refresh_gold_rag",
        "verify_rag_vector_search",
    }
    assert {"verify_gold_promoted"} == rag_dag.get_task("refresh_gold_rag").upstream_task_ids
    assert {"refresh_gold_rag"} == rag_dag.get_task("verify_rag_vector_search").upstream_task_ids
    assert rag_dag.get_task("refresh_gold_rag").retries >= 3

    promote = _dag(bag).get_task("promote_gold")
    assert any("gld_fact_trips" in str(outlet) for outlet in promote.outlets)
