"""Shared Airflow wiring: config resolution and DAG defaults."""

import logging
import os
from datetime import datetime, timedelta

from sas_etl.params import merge_config

log = logging.getLogger(__name__)

DAGS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLE_DATA_DIR = os.path.join(DAGS_DIR, "sample_data")
OUTPUT_ROOT = os.environ.get("SAS_ETL_OUTPUT_DIR", "/tmp/sas_etl_output")

DEFAULT_ARGS = {
    "owner": "data-migration",
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}
START_DATE = datetime(2021, 1, 1)
TAGS = ["sas-migration"]


def resolve_config(defaults, variable_name, context):
    """defaults < Airflow Variable (JSON) < dag_run.conf; read at run time, not parse time."""
    from airflow.models import Variable

    variable = Variable.get(variable_name, default_var=None, deserialize_json=True) or {}
    dag_run = context.get("dag_run")
    run_conf = (dag_run.conf if dag_run is not None and dag_run.conf else {}) or {}
    cfg = merge_config(defaults, variable, run_conf)
    log.info("Resolved %s config: %s", variable_name, cfg)
    return cfg


def upstream_result(context, task_id):
    result = context["ti"].xcom_pull(task_ids=task_id)
    if not result:
        raise ValueError("No XCom result from task {}".format(task_id))
    return result
