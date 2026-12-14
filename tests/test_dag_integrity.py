"""DAG import, task ID, and dependency integrity tests."""

from __future__ import annotations

import importlib
from pathlib import Path

from airflow.models import DagBag


def test_dag_module_imports_cleanly() -> None:
    module = importlib.import_module("insurance_claims_dag")
    assert hasattr(module, "dag")
    assert module.dag.dag_id == "insurance_claims_processing"


def test_dagbag_has_no_import_errors(repo_root: Path) -> None:
    dagbag = DagBag(dag_folder=str(repo_root / "dags"), include_examples=False)
    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"
    assert "insurance_claims_processing" in dagbag.dags


def test_expected_task_ids_and_dependencies() -> None:
    module = importlib.import_module("insurance_claims_dag")
    dag = module.dag

    expected_task_ids = {
        "check_feed",
        "validate",
        "fraud_screen",
        "adjudicate",
        "load_register",
        "load_review_queue",
        "fraud_alert_branch",
        "load_fraud_alerts",
        "send_siu_alert",
        "skip_fraud_alert",
    }
    assert set(dag.task_ids) == expected_task_ids

    # Core linear & fan-out chain:
    # check_feed >> validate >> fraud_screen >> adjudicate >> [load_register, load_review_queue, fraud_alert_branch]
    assert dag.get_task("check_feed").downstream_task_ids == {"validate"}
    assert dag.get_task("validate").downstream_task_ids == {"fraud_screen"}
    assert dag.get_task("fraud_screen").downstream_task_ids == {"adjudicate"}
    assert dag.get_task("adjudicate").downstream_task_ids == {
        "load_register",
        "load_review_queue",
        "fraud_alert_branch",
    }

    # Fraud alert branching
    assert dag.get_task("fraud_alert_branch").downstream_task_ids == {
        "load_fraud_alerts",
        "skip_fraud_alert",
    }
    assert dag.get_task("load_fraud_alerts").downstream_task_ids == {"send_siu_alert"}
    assert dag.get_task("send_siu_alert").downstream_task_ids == set()
    assert dag.get_task("skip_fraud_alert").downstream_task_ids == set()
