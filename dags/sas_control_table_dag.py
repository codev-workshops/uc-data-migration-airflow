"""Control-table-driven batch run of SAS programs.

Airflow translation of ts-sas-legacy-analytics ``Macro/RunAll.sas`` and
``Macro/RunAll_ControlTable.sas``. See ``CONTROL_TABLE_MIGRATION.md`` for the
construct-by-construct mapping.

Trigger with an optional ``sysparm`` to run only some programs, e.g.::

    airflow dags trigger sas_control_table_runall --conf '{"sysparm": "test1.sas test4.sas"}'
"""

import html
import itertools
import json
import logging
import os
import posixpath
import re
import shlex
import shutil
from datetime import datetime
from operator import itemgetter

from airflow import DAG
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.state import State
from airflow.utils.task_group import TaskGroup

from sas_utils import loop, loop_control

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Batch-run parameters (the %let block in RunAll_ControlTable.sas)
# ---------------------------------------------------------------------------
ABORT = True
ABORT_CODES = {0, 1}  # return codes that let the run continue: {0} aborts on warnings too
MAX_THREADS = 10
FS = "/"
ENV = "prod"
BASE_DIR = os.environ.get("SAS_BASE_DIR", "/proj/009/tak491_303")
AUTOEXEC = FS.join([BASE_DIR, ENV, "autoexec.sas"])
SOURCE_DIR = FS.join([BASE_DIR, ENV, "programs"])
LOG_DIR = FS.join([BASE_DIR, ENV, "output", "logs"])
PRINT_DIR = FS.join([BASE_DIR, ENV, "output", "reports"])
SUMMARY_RPT_TYPE = "html"  # html or txt
SUMMARY_RPT = FS.join([LOG_DIR, "RunAll." + SUMMARY_RPT_TYPE])

SAS_COMMAND = os.environ.get("SAS_COMMAND", "sas")
SAS_OPTIONS = []  # e.g. ["-autoexec", AUTOEXEC]; RunAll_ControlTable.sas defines it but runs &sas alone

# "bash" runs SAS through BashOperator, "python" runs a PythonOperator stub,
# "auto" picks bash when SAS_COMMAND is on PATH.
EXECUTION_MODE = os.environ.get("SAS_EXECUTION_MODE", "auto")

# Return codes the PythonOperator stub reports, keyed by task name; can be
# overridden per run with dag_run.conf["stub_return_codes"].
STUB_RETURN_CODES = {"test_error": 2, "test_warning": 1}

# ---------------------------------------------------------------------------
# Control table (the `programs` dataset and its datalines)
# ---------------------------------------------------------------------------
_DATALINES = [
    (0, "..\\..\\..\\formats.sas"),
    (1, "test1.sas"),
    (1, "test2.sas"),
    (1, "test3.sas"),
    (2, "test4.sas"),
    (2, "test5.sas"),
    (3, "test_error.sas"),
    (3, "test_warning.sas"),
    (4, "test6.sas"),
    (4, "test7.sas"),
    (4, "test8.sas"),
    (4, "test9.sas"),
]

CONTROL_TABLE = [
    {
        "group": group,
        "program": program,
        "env": ENV,
        "source": SOURCE_DIR,
        "log": LOG_DIR,
        "print": PRINT_DIR,
    }
    for group, program in _DATALINES
]

# SAS status_code. format used by the summary report
_STATUS_TEXT = {
    0: "SAS Ended Successfully",
    1: "SAS Ended With Warnings",
    2: "SAS Ended With Errors",
    3: "User issued the ABORT statement",
    4: "User issued the ABORT RETURN statement",
    5: "User issued the ABORT ABEND statement",
    6: "SAS internal error",
}


def describe_return_code(return_code):
    if return_code is None:
        return "Program was not run"
    if return_code < 0:
        return "SAS Failed to Initialize"
    return _STATUS_TEXT.get(return_code, "User specified RETURN code")


def prepare_program(row):
    """Derive path, basename, filename, fullpath and taskname (RunAll's data step)."""
    program = row["program"].replace("\\", FS)
    path, _, basename = program.rpartition(FS)
    filename, _, ext = basename.partition(".")
    ext = ext or "sas"
    fullpath = FS.join(part for part in (row.get("source"), path, filename + "." + ext) if part)
    taskname = re.sub(r"[^A-Za-z0-9_.-]", "_", filename)
    prepared = dict(row)
    prepared.update(
        path=path,
        basename=basename,
        filename=filename,
        ext=ext,
        fullpath=fullpath,
        taskname=taskname,
        logfile=posixpath.join(row.get("log") or LOG_DIR, filename + ".log"),
    )
    return prepared


def build_sas_command(program):
    """Return the shell command for one control-table row (swap to change the runner)."""
    parts = [SAS_COMMAND] + list(SAS_OPTIONS)
    if program.get("log"):
        parts += ["-log", program["log"]]
    if program.get("print"):
        parts += ["-print", program["print"]]
    parts += ["-sysin", program["fullpath"]]
    return " ".join(shlex.quote(part) for part in parts)


COMMAND_BUILDER = build_sas_command

PROGRAMS = sorted(
    (prepare_program(row) for row in CONTROL_TABLE),
    key=itemgetter("group", "program"),
)


# ---------------------------------------------------------------------------
# sysparm filter
# ---------------------------------------------------------------------------
def selected_basenames(context):
    """Basenames requested via dag_run.conf["sysparm"], or None to run everything."""
    conf = (context.get("dag_run") and context["dag_run"].conf) or {}
    sysparm = conf.get("sysparm")
    if not sysparm:
        return None
    return set(loop(sysparm, lambda word, __iter__: word, dlm=" ,"))


def is_selected(program, context):
    selected = selected_basenames(context)
    return selected is None or program["basename"] in selected


class _SysparmFilterMixin:
    """Skip the task when its program is not in the sysparm list."""

    sas_program = None

    def pre_execute(self, context):
        if not is_selected(self.sas_program, context):
            raise AirflowSkipException(
                "%s not selected by sysparm" % self.sas_program["basename"]
            )
        super().pre_execute(context)


class SasBashOperator(_SysparmFilterMixin, BashOperator):
    pass


class SasPythonOperator(_SysparmFilterMixin, PythonOperator):
    pass


# ---------------------------------------------------------------------------
# Program tasks (systask command ... nowait)
# ---------------------------------------------------------------------------
def _bash_command(program, command_builder):
    # Always exit 0 and report SAS's return code on the last stdout line, which
    # BashOperator pushes to XCom; the group gate decides whether to abort.
    status_fmt = '\\n{"return_code": %s, "log": %s}\\n'
    return "%s\nrc=$?\nprintf %s \"$rc\" %s\n" % (
        command_builder(program),
        shlex.quote(status_fmt),
        shlex.quote(json.dumps(program["logfile"])),
    )


def run_program_stub(program, command, **context):
    """Stand-in for SAS: log the command and report a configured return code."""
    conf = (context.get("dag_run") and context["dag_run"].conf) or {}
    return_codes = dict(STUB_RETURN_CODES)
    return_codes.update(conf.get("stub_return_codes") or {})
    return_code = int(return_codes.get(program["taskname"], 0))
    log.info("Would run: %s", command)
    log.info("%s: return code %s (%s)", program["basename"], return_code, describe_return_code(return_code))
    return {"return_code": return_code, "log": program["logfile"], "command": command}


def resolve_execution_mode():
    if EXECUTION_MODE in ("bash", "python"):
        return EXECUTION_MODE
    return "bash" if shutil.which(SAS_COMMAND) else "python"


def make_program_task(program, command_builder=None):
    command_builder = command_builder or COMMAND_BUILDER
    if resolve_execution_mode() == "bash":
        task = SasBashOperator(
            task_id=program["taskname"],
            bash_command=_bash_command(program, command_builder),
            do_xcom_push=True,
        )
    else:
        task = SasPythonOperator(
            task_id=program["taskname"],
            python_callable=run_program_stub,
            op_kwargs={"program": program, "command": command_builder(program)},
        )
    task.sas_program = program
    return task


# ---------------------------------------------------------------------------
# Status collection (the &status macro variables)
# ---------------------------------------------------------------------------
def _parse_status(value):
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return json.loads(value)
        except ValueError:
            return None
    return None


def task_state(task_id, context):
    dag_run = context.get("dag_run")
    ti = dag_run.get_task_instance(task_id) if dag_run else None
    return ti.state if ti else None


def program_status(task_id, program, context):
    state = task_state(task_id, context)
    status = _parse_status(context["ti"].xcom_pull(task_ids=task_id)) or {}
    return_code = status.get("return_code")
    if return_code is None and state in (State.SUCCESS, State.FAILED):
        return_code = -1
    return {
        "program": program["program"],
        "task_id": task_id,
        "state": state,
        "return_code": None if return_code is None else int(return_code),
        "results": describe_return_code(return_code),
        "log": status.get("log") or program["logfile"],
    }


# ---------------------------------------------------------------------------
# Group gate (waitfor _all_ + %if abort=Y and not %index(abort_codes, &status))
# ---------------------------------------------------------------------------
def check_group(group, task_programs, previous_gate, **context):
    if previous_gate:
        if task_state(previous_gate, context) != State.SUCCESS:
            raise AirflowSkipException("Group %s not run: an earlier group aborted" % group)

    statuses = [program_status(task_id, program, context) for task_id, program in task_programs]
    ran = [s for s in statuses if s["return_code"] is not None]
    failed = [s for s in ran if s["return_code"] not in ABORT_CODES]
    for status in statuses:
        log.info("group %s %-24s rc=%s %s", group, status["program"], status["return_code"], status["results"])
    if ABORT and failed:
        raise AirflowFailException(
            "Aborting after group %s: %s"
            % (group, ", ".join("%s (rc=%s)" % (s["program"], s["return_code"]) for s in failed))
        )
    return {"group": group, "ran": len(ran), "failed": len(failed)}


# ---------------------------------------------------------------------------
# Summary report
# ---------------------------------------------------------------------------
_ROW_STYLE = {None: "background:lightyellow", 0: "", 1: "background:orange"}


def render_html(statuses, run_date):
    rows = []
    for s in statuses:
        style = _ROW_STYLE.get(s["return_code"], "background:red")
        rows.append(
            '<tr style="%s"><td>%s</td><td>%s</td><td>%s</td><td><a href="file://%s">%s</a></td></tr>'
            % (
                style,
                html.escape(s["program"]),
                "" if s["return_code"] is None else s["return_code"],
                html.escape(s["results"]),
                html.escape(s["log"], quote=True),
                html.escape(s["log"]),
            )
        )
    return (
        "<html><head><title>RunAll Summary Report</title></head><body>"
        "<h1>RunAll Summary Report</h1><h2>%s</h2>"
        '<table border="1" cellpadding="4" cellspacing="0">'
        "<tr><th>Program Name</th><th>Return Code</th><th>Results</th><th>Program Log</th></tr>"
        "%s</table></body></html>\n" % (run_date, "".join(rows))
    )


def render_text(statuses, run_date):
    header = "%-32s %-6s %-40s %s" % ("Program Name", "RC", "Results", "Program Log")
    lines = ["RunAll Summary Report", run_date, header, "-" * len(header)]
    for s in statuses:
        rc = "" if s["return_code"] is None else str(s["return_code"])
        lines.append("%-32s %-6s %-40s %s" % (s["program"], rc, s["results"], s["log"]))
    return "\n".join(lines) + "\n"


def summary_report(task_programs, **context):
    statuses = [
        program_status(task_id, program, context)
        for task_id, program in task_programs
        if is_selected(program, context)
    ]
    run_date = context["execution_date"].strftime("%d%b%Y").upper()
    text = render_text(statuses, run_date)
    log.info("\n%s", text)

    report = render_html(statuses, run_date) if SUMMARY_RPT_TYPE == "html" else text
    report_path = SUMMARY_RPT
    try:
        os.makedirs(os.path.dirname(report_path), exist_ok=True)
        with open(report_path, "w") as handle:
            handle.write(report)
        log.info("Summary report written to %s", report_path)
    except OSError as exc:
        log.warning("Could not write summary report to %s: %s", report_path, exc)
        report_path = None

    failed = [s for s in statuses if s["return_code"] is not None and s["return_code"] not in ABORT_CODES]
    context["ti"].xcom_push(key="statuses", value=statuses)
    context["ti"].xcom_push(key="report_path", value=report_path)
    if failed:
        raise AirflowFailException(
            "%d program(s) ended outside ABORT_CODES %s: %s"
            % (len(failed), sorted(ABORT_CODES), ", ".join(s["program"] for s in failed))
        )
    return {"report_path": report_path, "programs": len(statuses)}


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="sas_control_table_runall",
    description="RunAll.sas: control-table-driven SAS batch run",
    default_args={"owner": "airflow", "retries": 0},
    start_date=datetime(2021, 1, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    concurrency=MAX_THREADS,
    tags=["sas-migration", "runall"],
) as dag:
    all_task_programs = []
    previous_gate = None

    for group, group_rows in itertools.groupby(PROGRAMS, key=itemgetter("group")):
        group_rows = list(group_rows)
        tasknames = [row["taskname"] for row in group_rows]
        duplicates = {name for name in tasknames if tasknames.count(name) > 1}
        if duplicates:
            raise ValueError("Group %s has duplicate task names: %s" % (group, sorted(duplicates)))

        with TaskGroup(group_id="group_%s" % group) as task_group:
            tasks = loop_control(group_rows, lambda __iter__, **row: make_program_task(row))
            task_programs = [(task.task_id, task.sas_program) for task in tasks]
            gate = PythonOperator(
                task_id="check_abort",
                python_callable=check_group,
                op_kwargs={
                    "group": group,
                    "task_programs": task_programs,
                    "previous_gate": previous_gate.task_id if previous_gate else None,
                },
                trigger_rule="all_done",
            )
            tasks >> gate

        if previous_gate is not None:
            previous_gate >> tasks
        previous_gate = gate
        all_task_programs.extend(task_programs)

    report = PythonOperator(
        task_id="summary_report",
        python_callable=summary_report,
        op_kwargs={"task_programs": all_task_programs},
        trigger_rule="all_done",
    )
    previous_gate >> report
