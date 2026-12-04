"""Airflow replacement for %subset_data (ts-sas-legacy-analytics/Macro/subset_data.sas).

Config (Variable ``sas_subset_data_config`` JSON, overridable via dag_run.conf):

  data     input dataset spec (CSV path or {"type": "sql", ...}); see sas_etl/io.py
  out      output dataset spec (CSV path or SQL table)
  where    WHERE expression (SAS operators or pandas query syntax), renamed names
  if       subsetting IF expression, applied after OBS=
  firstobs / lastobs   FIRSTOBS= / OBS= data set options (1-based, inclusive)
  obs      non-contiguous observation list, e.g. "1-5 or 11-15 or 20"
  keep / drop          SAS variable lists (A-C, x1-x3, _numeric_, prefix:)
  rename   "OLD=NEW OLD2=NEW2" or {"OLD": "NEW"}
  drop_all_missing_rows  drop completely blank records (macro usage example 3)
  expected_row_count / expected_checksum   optional golden values for validation
"""

import os

from airflow import DAG
from airflow.operators.python import PythonOperator

from sas_etl.airflow_support import (DEFAULT_ARGS, OUTPUT_ROOT, SAMPLE_DATA_DIR, START_DATE, TAGS,
                                     resolve_config, upstream_result)
from sas_etl.io import count_records, normalize_spec, read_dataset, row_digest, write_dataset
from sas_etl.params import require
from sas_etl.subset import parse_rename, subset_data
from sas_etl.validation import Checks, add_expected_checks, missing_rows

VARIABLE = "sas_subset_data_config"
DEFAULTS = {
    "data": os.path.join(SAMPLE_DATA_DIR, "bank", "CUST_ACCOUNTS.csv"),
    "out": os.path.join(OUTPUT_ROOT, "subset_data", "CUST_ACCOUNTS_ACTIVE_LENDING.csv"),
    "rename": "CURRENT_BALANCE=BALANCE",
    "where": 'ACCOUNT_STATUS = "A" and ACCOUNT_TYPE in ("CC", "MTG", "HELC", "AUTO", "PERS", "LOC")',
    "if": "BALANCE gt 0",
    "firstobs": None,
    "lastobs": None,
    "obs": None,
    "keep": "ACCOUNT_ID CUSTOMER_ID ACCOUNT_TYPE OPEN_DATE BALANCE CREDIT_LIMIT INTEREST_RATE",
    "drop": None,
    "drop_all_missing_rows": False,
}


def run_subset(**context):
    cfg = resolve_config(DEFAULTS, VARIABLE, context)
    df = read_dataset(require(cfg, "data"))
    out = subset_data(
        df, where=cfg.get("where"), if_=cfg.get("if"), firstobs=cfg.get("firstobs"),
        lastobs=cfg.get("lastobs"), obs=cfg.get("obs"), keep=cfg.get("keep"),
        drop=cfg.get("drop"), rename=cfg.get("rename"),
        drop_all_missing_rows=bool(cfg.get("drop_all_missing_rows")))
    write_dataset(out, require(cfg, "out"))
    return {
        "config": cfg,
        "input_rows": int(len(df)),
        "output_rows": int(len(out)),
        "output_columns": [str(c) for c in out.columns],
        "output_checksum": row_digest(out),
    }


def validate_subset(**context):
    produced = upstream_result(context, "subset_data")
    cfg = produced["config"]
    checks = Checks("subset_data")

    source = read_dataset(cfg["data"])
    checks.equal("input fully read (records in source vs rows read)",
                 produced["input_rows"], count_records(cfg["data"]))
    checks.equal("input rows unchanged since subset", len(source), produced["input_rows"])

    out = read_dataset(cfg["out"])
    if normalize_spec(cfg["out"])["type"] == "csv":
        checks.equal("output records on disk", count_records(cfg["out"]), produced["output_rows"])
    checks.equal("output row count", len(out), produced["output_rows"])
    checks.equal("output columns", [str(c) for c in out.columns], produced["output_columns"])
    checks.check("output rows <= input rows", len(out) <= len(source),
                 "output={} input={}".format(len(out), len(source)))
    checks.equal("output checksum (MD5 over sorted rows)", row_digest(out), produced["output_checksum"])

    renamed = source.rename(columns={
        c: parse_rename(cfg.get("rename")).get(c, c) for c in source.columns})
    renamed.columns = [str(c) for c in renamed.columns]
    upper = {c.upper(): c for c in renamed.columns}
    projected = [upper.get(c.upper()) for c in produced["output_columns"]]
    if None in projected:
        checks.check("output columns exist in (renamed) input", False, produced["output_columns"])
    else:
        source_view = renamed[projected]
        source_view.columns = produced["output_columns"]
        checks.equal("every output row exists in the input", missing_rows(out, source_view, out.columns), 0)
    add_expected_checks(checks, cfg, len(out), produced["output_checksum"])
    result = checks.finish()
    result["rows_removed"] = produced["input_rows"] - produced["output_rows"]
    return result


with DAG(
    dag_id="sas_subset_data",
    description="SAS %subset_data -> rename/where/obs/if/keep/drop, plus row-count/checksum validation",
    default_args=DEFAULT_ARGS,
    start_date=START_DATE,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=TAGS,
) as dag:
    subset = PythonOperator(task_id="subset_data", python_callable=run_subset)
    validate = PythonOperator(task_id="validate_subset", python_callable=validate_subset)
    subset >> validate
