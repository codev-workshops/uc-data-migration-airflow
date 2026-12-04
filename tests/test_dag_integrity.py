import os

import pytest

airflow = pytest.importorskip("airflow")

DAGS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dags")
EXPECTED = {
    "sas_export_csv": ("export_csv", "validate_export"),
    "sas_subset_data": ("subset_data", "validate_subset"),
    "sas_compare": ("compare", "validate_compare"),
    "sas_dedup_string": ("dedup_string", "validate_dedup"),
}


def test_dags_import_and_shape():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=DAGS, include_examples=False)
    assert bag.import_errors == {}
    assert set(EXPECTED) <= set(bag.dag_ids)
    for dag_id, (transform, validate) in EXPECTED.items():
        dag = bag.get_dag(dag_id)
        assert dag.schedule_interval is None and dag.catchup is False
        assert dag.get_task(validate).upstream_task_ids == {transform}
