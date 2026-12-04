# SAS control-table batch run → Airflow

`sas_control_table_dag.py` (DAG id `sas_control_table_runall`) is the Airflow version of
`ts-sas-legacy-analytics/Macro/RunAll.sas` driven by `Macro/RunAll_ControlTable.sas`.
`sas_utils.py` holds Python versions of `%loop`, `%loop_control` and `%execute_macro`.

## Files

| File | Purpose |
|---|---|
| `sas_control_table_dag.py` | Control table, config constants, one task per program, group gates, summary report |
| `sas_utils.py` | `loop`, `loop_control`, `execute_macro` (standard library only) |
| `CONTROL_TABLE_MIGRATION.md` | This document |

## Construct mapping

| SAS construct | Airflow equivalent |
|---|---|
| `%let abort=Y; %let abort_codes=0 1; %let max_threads=10; %let env=prod; %let source/log/print=...` | Module constants `ABORT = True`, `ABORT_CODES = {0, 1}`, `MAX_THREADS = 10`, `ENV = "prod"`, `SOURCE_DIR`, `LOG_DIR`, `PRINT_DIR`, `SUMMARY_RPT_TYPE`, `SUMMARY_RPT`. `BASE_DIR` comes from the `SAS_BASE_DIR` environment variable. |
| `programs` dataset (`group program env source log print` + `datalines`) | `CONTROL_TABLE`: a list of dicts with the same columns, seeded with the same 12 rows |
| `proc sort data=programs; by group program;` | `PROGRAMS = sorted(..., key=itemgetter("group", "program"))` |
| RunAll data step that derives `path`, `basename`, `filename`, `ext`, `fullpath`, `taskname`, `status` | `prepare_program(row)` |
| Generated `systask command "sas -log ... -print ... -sysin ..."` | `build_sas_command(program)` builds the command line; `make_program_task()` wraps it in a `BashOperator` (`SasBashOperator`), or a `PythonOperator` stub (`SasPythonOperator` → `run_program_stub`) when SAS is not installed. Replace `COMMAND_BUILDER` or pass `command_builder=` to change the runner. |
| `group` variable | One `TaskGroup` per group (`group_0` … `group_4`) |
| `systask ... nowait` (programs of a group run at once) | Tasks in a `TaskGroup` have no edges between them, so they run in parallel |
| `max_threads` | DAG `concurrency=MAX_THREADS` |
| `waitfor _all_ task1 task2 ...` | `group_N.check_abort` with `trigger_rule="all_done"` waits for every task in the group; `check_abort >> <next group's tasks>` is the barrier |
| `status=` macro variable per program (`&test1`, `&test2`, ...) | XCom `return_value` of each program task: `{"return_code": rc, "log": "<LOG_DIR>/<program>.log"}`. The task id is the program's file name, as the macro variable name was. |
| `%if (%upcase(&abort)=Y and not %index(&abort_codes,&status)) %then %return;` | `check_group()` pulls the group's XComs and raises `AirflowFailException` when `ABORT` is set and any return code is not in `ABORT_CODES`. The next group's tasks become `upstream_failed`, and each later gate sees that the previous gate did not succeed and skips itself, which skips the groups after it. |
| `&sysparm` basename filter | `dag_run.conf["sysparm"]`: space- or comma-separated basenames (`"test1.sas test4.sas"`). Programs not listed skip themselves in `pre_execute` and are left out of the summary, as RunAll deletes them from the `status` dataset. |
| `proc format value status_code` | `describe_return_code()` |
| RunAll summary report (`proc report`, `summary_rpt_type=html`) | `summary_report` task (`trigger_rule="all_done"`) pulls every program's XCom, logs a text table, writes `SUMMARY_RPT` (HTML with the same row colours, or text), and pushes `statuses` and `report_path` to XCom |
| `%loop(list, dlm=, mname=)` | `sas_utils.loop(items, func, dlm=" ")` calls `func(word, __iter__)` per token |
| `%loop_control(control=, mname=)` | `sas_utils.loop_control(control, func)` calls `func(**row, __iter__=n)` per record; the DAG builds each group's tasks with it |
| `%execute_macro(name)` | `sas_utils.execute_macro(name, registry, *args, sasautos=None, **kwargs)`: looks in the registry dict, then the `sasautos` modules; no-op when not found |

## Running it

```bash
docker exec airflow_scheduler airflow dags trigger sas_control_table_runall
docker exec airflow_scheduler airflow dags trigger sas_control_table_runall \
  --conf '{"sysparm": "test1.sas test4.sas"}'
docker exec airflow_scheduler airflow dags trigger sas_control_table_runall \
  --conf '{"stub_return_codes": {"test_error": 0}}'
```

Execution mode is chosen when the DAG file is parsed, from the `SAS_EXECUTION_MODE`
environment variable: `bash`, `python`, or `auto` (default: `bash` when `SAS_COMMAND`, default
`sas`, is on the `PATH`). The stock `apache/airflow:2.0.0` image has no SAS, so the stub runs. It
logs the command it would run and returns codes from `STUB_RETURN_CODES` (`test_error` → 2,
`test_warning` → 1, others → 0). That reproduces the sample run: groups 0–3 run, group 3 aborts
on `test_error.sas`, group 4 does not run, and the summary lists group 4 as "Program was not run".

## Semantic differences

### SAS systask exit codes vs Airflow task states

- SAS reports a numeric return code per program (0 OK, 1 warnings, 2 errors, 3–6 ABORT/internal
  errors, negative = SAS failed to start). Airflow only has task states (`success`, `failed`,
  `skipped`, `upstream_failed`).
- So the program task does not fail on a non-zero code. The Bash command always exits 0 and prints
  the code as JSON on its last stdout line, which goes to XCom, and the group gate compares it to
  `ABORT_CODES`. A warning (rc 1) shows as a green task, like RunAll continuing.
- A program task that fails in Airflow itself (worker crash, bad command, timeout) has no XCom. It
  is counted as rc -1 ("SAS Failed to Initialize"), which is never in `ABORT_CODES`.
- The abort shows up as a red `group_N.check_abort`. RunAll itself finishes normally after an
  abort, but `summary_report` fails after writing the report when any program ended outside
  `ABORT_CODES`, so the DAG run is marked failed. With `ABORT = False` every group still runs,
  and the run still ends failed if any code is outside `ABORT_CODES`.
- `max_threads` in RunAll splits a large group into batches of `max_threads` programs with a
  `waitfor` after each batch. Airflow's `concurrency` caps the number of running tasks at once
  and starts the next task as soon as a slot frees. No extra barrier is added inside a group.

### SAS macro-variable scoping vs Python function scope

- RunAll creates `%global` status variables named after each program, and deletes them with
  `%symdel` before each run. XCom is scoped to one task in one DAG run, so values from an earlier
  run cannot leak in, and nothing needs deleting.
- `%loop` and `%loop_control` share `&word`, `&__iter__` and the control columns with the child
  macro through macro scope, which is why the SAS notes warn against changing `__iter__` in nested
  calls. In Python they are plain arguments (`func(word, __iter__)`, `func(**row, __iter__=n)`),
  so nested loops each keep their own counter and changing an argument has no effect on the caller.
- `loop_control` passes only the columns that `func` accepts unless it takes `**kwargs`. SAS defines
  every column as a macro variable whether the child macro uses it or not.
- `execute_macro` looks names up in a registry and modules. SAS searches compiled macro catalogs,
  `SASMSTORE`, and the `SASAUTOS` directories. Lookups ignore case, like SAS macro names.

### `env` / path-derived config vs Airflow Variables and Connections

- RunAll_ControlTable.sas builds every path from `&base`, `&env` and `&fs`. The DAG does the same
  with module constants, and reads `SAS_BASE_DIR`, `SAS_COMMAND` and `SAS_EXECUTION_MODE` from
  the environment so the file can run in different environments without changes.
- In a shared Airflow deployment, move these values to Airflow Variables (for example
  `Variable.get("sas_base_dir")`), and keep credentials used by SAS programs (`autoexec.sas`
  LIBNAMEs, database logins) in Airflow Connections or a secrets backend rather than in the
  control table. Read Variables inside tasks, not at module level, so DAG parsing does not hit the
  metadata database.
- The control table's `env` column is kept and passed through. To run programs from more than one
  environment, set `source`, `log` and `print` per row, as described in RunAll_ControlTable.sas.
- The sample row `..\..\..\formats.sas` uses Windows separators while `fs=/`. `prepare_program`
  treats `\` as a separator, so the task is named `formats` and runs
  `<SOURCE_DIR>/../../../formats.sas`.
