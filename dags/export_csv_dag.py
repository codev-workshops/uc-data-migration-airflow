"""Airflow replacement for %export_csv (ts-sas-legacy-analytics/Macro/export_csv.sas).

Config (Variable ``sas_export_csv_config`` JSON, overridable per run via dag_run.conf):

  data            dataset spec or list of specs (SET A B concatenation); see sas_etl/io.py
  where           optional filter, the DATA=(where=(...)) data set option
  path            output file, or an existing directory (writes <member>.csv)
  replace/label/header   SAS booleans (Y/N, 1/0, ...); macro defaults N/N/Y
  lrecl           maximum record length (default 32767)
  labels          {column: label} used for the header when label=Y
  missing_numeric text for missing numerics (SAS MISSING= option, default ".")
  numeric_format  "best12" (SAS default for unformatted numerics) or "raw"
  expected_row_count / expected_checksum   optional golden values for validation
"""

import csv
import hashlib
import os
from collections import Counter

import pandas as pd
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator

from sas_etl.airflow_support import (DEFAULT_ARGS, OUTPUT_ROOT, SAMPLE_DATA_DIR, START_DATE, TAGS,
                                     resolve_config, upstream_result)
from sas_etl.export_csv import OutputExistsError, export_csv, header_fields, render_rows
from sas_etl.io import count_records, dataset_name, file_md5, normalize_spec, read_dataset
from sas_etl.params import as_bool, require
from sas_etl.sas_expr import apply_filter
from sas_etl.validation import Checks, add_expected_checks

VARIABLE = "sas_export_csv_config"
DEFAULTS = {
    "data": os.path.join(SAMPLE_DATA_DIR, "bank", "CUST_ACCOUNTS.csv"),
    "where": None,
    "path": os.path.join(OUTPUT_ROOT, "export_csv"),
    "create_output_dir": True,
    "replace": "Y",
    "label": "N",
    "header": "Y",
    "lrecl": 32767,
    "labels": {},
    "delimiter": ",",
    "missing_numeric": ".",
    "numeric_format": "best12",
}


def _specs(cfg):
    data = require(cfg, "data")
    return [normalize_spec(s) for s in (data if isinstance(data, list) else [data])]


def load_input(cfg):
    frames = [read_dataset(spec) for spec in _specs(cfg)]
    df = pd.concat(frames, ignore_index=True, sort=False) if len(frames) > 1 else frames[0]
    return apply_filter(df, cfg.get("where")).reset_index(drop=True)


def run_export(**context):
    cfg = resolve_config(DEFAULTS, VARIABLE, context)
    df = load_input(cfg)
    path = require(cfg, "path")
    if cfg.get("create_output_dir") and not os.path.splitext(path)[1]:
        os.makedirs(path, exist_ok=True)
    try:
        result = export_csv(
            df, path, cfg.get("member_name") or dataset_name(_specs(cfg)[0]),
            replace=cfg.get("replace", "N"), label=cfg.get("label", "N"),
            header=cfg.get("header", "Y"), lrecl=cfg.get("lrecl", 32767),
            delimiter=cfg.get("delimiter", ","), labels=cfg.get("labels"),
            missing_numeric=cfg.get("missing_numeric", "."),
            numeric_format=cfg.get("numeric_format", "best12"))
    except OutputExistsError as exc:
        # SAS: WARNING + syscc=4 + no output. Skip this task and its validation.
        raise AirflowSkipException(str(exc))
    result.update({"config": cfg, "input_rows": int(len(df)), "file_md5": file_md5(result["path"])})
    return result


def validate_export(**context):
    produced = upstream_result(context, "export_csv")
    cfg = produced["config"]
    checks = Checks("export_csv")

    df = load_input(cfg)
    if not cfg.get("where"):
        source_rows = sum(count_records(s) for s in _specs(cfg))
        checks.equal("input fully read (records in source vs rows read)", produced["input_rows"], source_rows)
    checks.equal("input rows unchanged since export", len(df), produced["input_rows"])
    checks.equal("output file unchanged since export (MD5)", file_md5(produced["path"]), produced["file_md5"])

    with open(produced["path"], newline="", encoding="utf-8") as handle:
        records = [r for r in csv.reader(handle, delimiter=cfg.get("delimiter", ",")) if r]
    if as_bool("HEADER", cfg.get("header", "Y")) and len(df):
        expected_header = header_fields(df.columns, as_bool("LABEL", cfg.get("label", "N")), cfg.get("labels"))
        checks.equal("header row", records[0] if records else None, expected_header)
        records = records[1:]
    checks.equal("row count (input rows vs output data records)", len(records), len(df))

    expected = render_rows(df, cfg.get("missing_numeric", "."), cfg.get("numeric_format", "best12"))
    out_counter, exp_counter = Counter(map(tuple, records)), Counter(map(tuple, expected))
    checks.check("every input row written exactly once (sorted-row multiset)", out_counter == exp_counter,
                 "{} output rows not expected, {} expected rows missing".format(
                     sum((out_counter - exp_counter).values()), sum((exp_counter - out_counter).values())))
    digest = hashlib.md5("\n".join(sorted("\x1f".join(r) for r in records)).encode("utf-8")).hexdigest()
    add_expected_checks(checks, cfg, len(records), digest)
    result = checks.finish()
    result.update({"row_checksum_md5": digest, "file_md5": produced["file_md5"]})
    return result


with DAG(
    dag_id="sas_export_csv",
    description="SAS %export_csv -> CSV with header/DSD quoting, plus row-count/checksum validation",
    default_args=DEFAULT_ARGS,
    start_date=START_DATE,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=TAGS,
) as dag:
    export = PythonOperator(task_id="export_csv", python_callable=run_export)
    validate = PythonOperator(task_id="validate_export", python_callable=validate_export)
    export >> validate
