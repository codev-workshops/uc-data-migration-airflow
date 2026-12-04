"""Airflow replacement for %dedup_string (ts-sas-legacy-analytics/Macro/dedup_string.sas).

Removes duplicate *tokens inside a string column*, row by row (it is not PROC SORT NODUPKEY:
rows are never removed). Semantics: KEEP FIRST occurrence, case-insensitive match, first
spelling and original token order preserved.

Config (Variable ``sas_dedup_string_config`` JSON, overridable via dag_run.conf):

  data / out   input and output dataset specs (CSV path or SQL table)
  invar        column holding the delimited string (required)
  outvar       result column (default: overwrite invar)
  dlm          token delimiter characters (default " ")
  out_dlm      delimiter used to rebuild the string (CATX(' ', ...) => " ")
  legacy_space_only  "Y" = reproduce the shipped macro, whose SCAN() ignores DLM=
  expected_row_count / expected_checksum   optional golden values for validation
"""

import os

from airflow import DAG
from airflow.operators.python import PythonOperator

from sas_etl.airflow_support import (DEFAULT_ARGS, OUTPUT_ROOT, SAMPLE_DATA_DIR, START_DATE, TAGS,
                                     resolve_config, upstream_result)
from sas_etl.dedup import dedup_string, dedup_tokens, split_tokens
from sas_etl.io import canonical_rows, canonical_value, count_records, read_dataset, row_digest, write_dataset
from sas_etl.params import as_bool, require
from sas_etl.validation import Checks, add_expected_checks

VARIABLE = "sas_dedup_string_config"
DEFAULTS = {
    "data": os.path.join(SAMPLE_DATA_DIR, "dedup", "CUSTOMER_PRODUCTS.csv"),
    "out": os.path.join(OUTPUT_ROOT, "dedup_string", "CUSTOMER_PRODUCTS_DEDUP.csv"),
    "invar": "PRODUCT_CODES",
    "outvar": "PRODUCT_CODES_DEDUP",
    "dlm": " ",
    "out_dlm": " ",
    "legacy_space_only": "N",
}


def _options(cfg):
    return {"dlm": cfg.get("dlm") or " ", "out_dlm": cfg.get("out_dlm") or " ",
            "legacy_space_only": as_bool("LEGACY_SPACE_ONLY", cfg.get("legacy_space_only", "N"))}


def run_dedup(**context):
    cfg = resolve_config(DEFAULTS, VARIABLE, context)
    df = read_dataset(require(cfg, "data"))
    out, source, target = dedup_string(df, require(cfg, "invar"), cfg.get("outvar"), **_options(cfg))
    write_dataset(out, require(cfg, "out"))
    changed = sum(1 for a, b in zip(df[source].tolist(), out[target].tolist())
                  if canonical_value(a) != canonical_value(b))
    return {
        "config": cfg,
        "source_column": str(source),
        "target_column": str(target),
        "input_rows": int(len(df)),
        "output_rows": int(len(out)),
        "rows_changed": changed,
        "output_checksum": row_digest(out),
    }


def validate_dedup(**context):
    produced = upstream_result(context, "dedup_string")
    cfg = produced["config"]
    opts = _options(cfg)
    checks = Checks("dedup_string")

    source_df = read_dataset(cfg["data"])
    out = read_dataset(cfg["out"])
    checks.equal("input fully read (records in source vs rows read)",
                 produced["input_rows"], count_records(cfg["data"]))
    checks.equal("row count preserved (input vs output)", len(out), len(source_df))
    checks.equal("output row count reported", len(out), produced["output_rows"])
    checks.equal("output checksum (MD5 over sorted rows)", row_digest(out), produced["output_checksum"])

    source, target = produced["source_column"], produced["target_column"]
    untouched = [str(c) for c in source_df.columns if str(c) != target]
    checks.check("untouched columns preserved in order (row-by-row)",
                 canonical_rows(source_df, untouched) == canonical_rows(out, untouched))

    wrong, duplicates = 0, 0
    split_dlm = " " if opts["legacy_space_only"] else opts["dlm"]
    for before, after in zip(source_df[source].tolist(), out[target].tolist()):
        if canonical_value(dedup_tokens(before, **opts)) != canonical_value(after):
            wrong += 1
        tokens = [t.upper() for t in split_tokens(after, opts["out_dlm"])] if canonical_value(after) else []
        if len(tokens) != len(set(tokens)):
            duplicates += 1
    checks.equal("rows whose result differs from keep-first recomputation", wrong, 0)
    checks.equal("rows still holding case-insensitive duplicate tokens", duplicates, 0)
    add_expected_checks(checks, cfg, len(out), produced["output_checksum"])
    result = checks.finish()
    result.update({"rows_changed": produced["rows_changed"], "split_dlm": split_dlm})
    return result


with DAG(
    dag_id="sas_dedup_string",
    description="SAS %dedup_string -> keep-first, case-insensitive token dedup, plus validation",
    default_args=DEFAULT_ARGS,
    start_date=START_DATE,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=TAGS,
) as dag:
    dedup = PythonOperator(task_id="dedup_string", python_callable=run_dedup)
    validate = PythonOperator(task_id="validate_dedup", python_callable=validate_dedup)
    dedup >> validate
