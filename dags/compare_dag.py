"""Airflow replacement for %compare (ts-sas-legacy-analytics/Macro/compare.sas).

Config (Variable ``sas_compare_config`` JSON, overridable via dag_run.conf):

  base / comp   two dataset specs, or two library directories of <MEMBER>.csv files
  by            BY variables: "ID1 ID2", {"MEMBER": "ID1 ID2"}, or a CSV keys file
                (first column member name, second column BY variables)
  filter        regex on base member names (library mode only)
  method        EXACT | ABSOLUTE | RELATIVE | PERCENT (PROC COMPARE METHOD=)
  criterion     fuzz for non-EXACT methods (default 0.000001)
  maxprint      "per_variable,total" difference listing limits (default "50,1000")
  checkobs      rows of the "records not in both" listing to print (0 = none, "MAX" = all)
  out_dir       where compare_report.txt / compare_report.json are written ("" = log only)
  fail_on_differences   fail validation when inputs differ (SAS only sets SYSINFO)
"""

import json
import logging
import os

from airflow import DAG
from airflow.operators.python import PythonOperator

from sas_etl.airflow_support import (DEFAULT_ARGS, OUTPUT_ROOT, SAMPLE_DATA_DIR, START_DATE, TAGS,
                                     resolve_config, upstream_result)
from sas_etl.compare import parse_maxprint, run_compare
from sas_etl.io import count_records, file_md5
from sas_etl.params import as_bool, one_of, require
from sas_etl.validation import Checks

log = logging.getLogger(__name__)

VARIABLE = "sas_compare_config"
DEFAULTS = {
    "base": os.path.join(SAMPLE_DATA_DIR, "compare", "base"),
    "comp": os.path.join(SAMPLE_DATA_DIR, "compare", "comp"),
    "by": os.path.join(SAMPLE_DATA_DIR, "compare", "keys.csv"),
    "filter": None,
    "method": "EXACT",
    "criterion": 0.000001,
    "maxprint": "50,1000",
    "checkobs": "MAX",
    "out_dir": os.path.join(OUTPUT_ROOT, "compare"),
    "fail_on_differences": "N",
}
METHODS = ("EXACT", "ABSOLUTE", "RELATIVE", "PERCENT")


def _input_md5(spec):
    return file_md5(spec["path"]) if spec.get("type") == "csv" else None


def run_compare_task(**context):
    cfg = resolve_config(DEFAULTS, VARIABLE, context)
    method = one_of("METHOD", cfg.get("method") or "EXACT", METHODS)
    report, text = run_compare(
        require(cfg, "base"), require(cfg, "comp"), by=cfg.get("by"), filter=cfg.get("filter"),
        method=method, criterion=float(cfg.get("criterion") or 0.000001),
        maxprint=parse_maxprint(cfg.get("maxprint")), checkobs=cfg.get("checkobs", 0))
    for line in text:
        log.info("%s", line)

    report_txt = report_json = None
    if cfg.get("out_dir"):
        os.makedirs(cfg["out_dir"], exist_ok=True)
        report_txt = os.path.join(cfg["out_dir"], "compare_report.txt")
        report_json = os.path.join(cfg["out_dir"], "compare_report.json")
        with open(report_txt, "w", encoding="utf-8") as handle:
            handle.write("\n".join(text) + "\n")
        with open(report_json, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2, sort_keys=True, default=str)
            handle.write("\n")

    for item in report["inputs_read"]:
        item["md5"] = _input_md5(item["spec"])
    keys = ("base", "compare", "base_obs", "comp_obs", "obs_in_both", "obs_base_only", "obs_comp_only",
            "values_unequal", "sysinfo")
    return {
        "config": cfg,
        "type": report["type"],
        "sysinfo": report["sysinfo"],
        "identical": report["identical"],
        "inputs_read": report["inputs_read"],
        "datasets": [{k: d[k] for k in keys} for d in report["datasets"]],
        "matched_members": sum(1 for r in report.get("libraries", []) if r["matched"] == "MATCHED"),
        "report_txt": report_txt,
        "report_json": report_json,
        "report_txt_md5": file_md5(report_txt) if report_txt else None,
        "report_json_md5": file_md5(report_json) if report_json else None,
    }


def validate_compare(**context):
    produced = upstream_result(context, "compare")
    cfg = produced["config"]
    checks = Checks("compare")

    inputs = produced["inputs_read"]
    expected_inputs = 2 * (produced["matched_members"] if produced["type"] == "LIB" else 1)
    checks.equal("number of inputs read", len(inputs), expected_inputs)
    for item in inputs:
        checks.equal("{} fully read (source records vs rows read)".format(item["name"]),
                     item["rows_read"], count_records(item["spec"]))
        if item.get("md5"):
            checks.equal("{} unchanged since compare (MD5)".format(item["name"]),
                         _input_md5(item["spec"]), item["md5"])

    checks.equal("one dataset report per compared pair", len(produced["datasets"]), expected_inputs // 2)
    for index, rep in enumerate(produced["datasets"]):
        base_in, comp_in = inputs[2 * index], inputs[2 * index + 1]
        label = "{} vs {}".format(rep["base"], rep["compare"])
        checks.equal(label + ": base obs = rows read", rep["base_obs"], base_in["rows_read"])
        checks.equal(label + ": compare obs = rows read", rep["comp_obs"], comp_in["rows_read"])
        checks.equal(label + ": base obs reconcile (both + base-only)",
                     rep["obs_in_both"] + rep["obs_base_only"], rep["base_obs"])
        checks.equal(label + ": compare obs reconcile (both + compare-only)",
                     rep["obs_in_both"] + rep["obs_comp_only"], rep["comp_obs"])

    if cfg.get("out_dir"):
        for kind in ("txt", "json"):
            path = produced["report_" + kind]
            ok = bool(path) and os.path.isfile(path) and os.path.getsize(path) > 0
            checks.check("report .{} produced".format(kind), ok, path)
            if ok:
                checks.equal("report .{} checksum (MD5)".format(kind), file_md5(path),
                             produced["report_{}_md5".format(kind)])
        if produced["report_json"] and os.path.isfile(produced["report_json"]):
            with open(produced["report_json"], encoding="utf-8") as handle:
                saved = json.load(handle)
            checks.equal("report JSON SYSINFO", saved.get("sysinfo"), produced["sysinfo"])
        if produced["report_txt"] and os.path.isfile(produced["report_txt"]):
            with open(produced["report_txt"], encoding="utf-8") as handle:
                text = handle.read()
            for rep in produced["datasets"]:
                checks.check("report text covers {}".format(rep["base"]), rep["base"] in text)
    if as_bool("FAIL_ON_DIFFERENCES", cfg.get("fail_on_differences", "N")):
        checks.check("BASE and COMPARE are identical", produced["identical"],
                     "SYSINFO={}".format(produced["sysinfo"]))
    result = checks.finish()
    result.update({"sysinfo": produced["sysinfo"], "identical": produced["identical"]})
    return result


with DAG(
    dag_id="sas_compare",
    description="SAS %compare (PROC COMPARE) -> pandas diff report, plus input/report validation",
    default_args=DEFAULT_ARGS,
    start_date=START_DATE,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=TAGS,
) as dag:
    compare = PythonOperator(task_id="compare", python_callable=run_compare_task)
    validate = PythonOperator(task_id="validate_compare", python_callable=validate_compare)
    compare >> validate
