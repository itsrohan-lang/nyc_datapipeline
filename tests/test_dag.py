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


def test_dag_loads_and_wiring():
    bag = _load_bag()
    assert not bag.import_errors, bag.import_errors
    dag = bag.get_dag("nyc_taxi_dataproc")
    assert dag is not None
    assert set(dag.task_ids) == {
        "download_new_months", "create_cluster", "run_medallion", "validate_output", "delete_cluster",
        "triage_failure", "done",
    }
    delete = dag.get_task("delete_cluster")
    assert "all_done" in str(delete.trigger_rule).lower()
    assert {"create_cluster", "run_medallion", "validate_output"} <= delete.upstream_task_ids
    triage = dag.get_task("triage_failure")
    assert "one_failed" in str(triage.trigger_rule).lower()
    assert {"create_cluster", "run_medallion", "validate_output"} <= triage.upstream_task_ids
    if getattr(triage, "custom_operator_name", None) == "@task.agent":  # Airflow 3 + Common AI
        assert triage.enable_hitl_review is True
    assert {"validate_output", "delete_cluster"} == dag.get_task("done").upstream_task_ids


def test_delete_cluster_arg_is_templated():
    bag = _load_bag()
    dag = bag.get_dag("nyc_taxi_dataproc")
    cleanup = dag.get_task("delete_cluster")

    assert cleanup.op_args == (dag.get_task("create_cluster").cluster_name,)
    assert "op_args" in cleanup.template_fields  # Airflow renders this at runtime
    cleanup.render_template_fields({"ts_nodash": "20260115T060000"})
    assert cleanup.op_args == ("nyc-taxi-20260115t060000",)
