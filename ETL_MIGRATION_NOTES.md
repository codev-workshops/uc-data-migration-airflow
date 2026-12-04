# ETL migration notes: SAS utility macros to Airflow 2.0 DAGs

This document maps four SAS macros from
[`codev-workshops/ts-sas-legacy-analytics`](https://github.com/codev-workshops/ts-sas-legacy-analytics)
(`Macro/`) to the Airflow DAGs in `dags/`. The target is the `apache/airflow:2.0.0` image in
`docker-compose.yml` (Python 3.6, pandas 1.1.5, LocalExecutor). The DAGs use only `PythonOperator`.
They do not use TaskFlow mapping or `expand()`, which Airflow 2.0 does not have.

| SAS macro | Airflow DAG file | `dag_id` | Transformation task | Validation task |
|---|---|---|---|---|
| `Macro/export_csv.sas` (+ `export_dlm.sas`) | `dags/export_csv_dag.py` | `sas_export_csv` | `export_csv` | `validate_export` |
| `Macro/subset_data.sas` | `dags/subset_data_dag.py` | `sas_subset_data` | `subset_data` | `validate_subset` |
| `Macro/compare.sas` | `dags/compare_dag.py` | `sas_compare` | `compare` | `validate_compare` |
| `Macro/dedup_string.sas` | `dags/dedup_string_dag.py` | `sas_dedup_string` | `dedup_string` | `validate_dedup` |

## Layout and common decisions

```
dags/
  export_csv_dag.py  subset_data_dag.py  compare_dag.py  dedup_string_dag.py
  .airflowignore            # keeps the scheduler from parsing sas_etl/ and sample_data/
  sas_etl/                  # Airflow-free translation logic (unit-tested in tests/)
    params.py               # %parmv replacement
    io.py                   # SAS dataset -> CSV file / SQL table; canonical row hashing
    sas_expr.py             # SAS WHERE/IF expression -> pandas query syntax
    export_csv.py  subset.py  compare.py  dedup.py
    airflow_support.py      # config layering, default_args
    validation.py           # check collection; fails the task on any mismatch
  sample_data/              # small inputs so every DAG runs as-is
tests/                      # pytest: translation logic + DagBag integrity
```

**SAS datasets become CSV files or SQL tables.** Each `data`/`out`/`base`/`comp` value is a dataset spec:

* `"path/to/MEMBER.csv"` or `{"type": "csv", "path": ..., "delimiter": ",", "dtype": {...}}`.
* `{"type": "sql", "conn_id": "postgres_default", "table": "schema.table"}`, or `"sql": "SELECT ..."` instead of `table`. The connection is resolved with `BaseHook.get_connection(conn_id).get_hook()`, so any DB-API hook with `get_pandas_df` works. SQL output uses `DataFrame.to_sql(if_exists="replace")`, which matches the SAS `data out;` overwrite.
* A SAS library (`libref`) becomes a directory of `<MEMBER>.csv` files. The member name is the file stem, matched case-insensitively.

**Macro parameters become config.** Each DAG has a `DEFAULTS` dict. The `export_csv`, `subset_data`, `compare` and `dedup_string` tasks merge three layers at run time (not at DAG parse time):

1. `DEFAULTS`
2. the JSON Airflow Variable `sas_<macro>_config`
3. `dag_run.conf`

So you can point a DAG at real data with `airflow variables set sas_subset_data_config '{"data": ...}'` or with "Trigger DAG w/ config". Keys use the SAS parameter names in lower case (`if` stays `if`). Output paths default to `$SAS_ETL_OUTPUT_DIR` (`/tmp/sas_etl_output` if unset). All DAGs use `schedule_interval=None` (manual or externally triggered), `catchup=False` and `max_active_runs=1`.

**`%parmv` becomes Python checks** (`sas_etl/params.py`):

* `_req=1` becomes `require()`.
* `_val=0 1` becomes `as_bool()`. It accepts the same spellings as `parmv`: `Y/YES/T/TRUE/ON/1` and `N/NO/F/FALSE/OFF/0`.
* `_val=POSITIVE` becomes `positive_int()`.
* `_val=ABSOLUTE EXACT ...` becomes `one_of()`.

They raise `ParameterError`, which fails the task. SAS sets `parmerr=1` and returns instead. `%seplist` and the other list utilities are plain Python lists or strings, so they have no DAG equivalent.

**Validation works the same way in every DAG.** The validation task re-reads the data from storage instead of trusting the transform's in-memory frame. It runs every check, logs `PASS`/`FAIL` for each one, and raises `ValidationError` if any check failed. The checksum is `row_digest()`: an MD5 over the sorted, canonicalised rows, so it ignores row order. Canonicalisation makes these values hash the same:

* `14`, `14.0` and `"14"`
* missing values (`NaN`, `None`, `""`)
* character values with or without trailing blanks
* non-integer numbers rounded to 15 significant digits (the precision SAS guarantees for doubles), so CSV parser noise such as `0.24100000000000002` does not change the hash

Every DAG also accepts optional `expected_row_count` / `expected_checksum` config values. Use them to compare against figures from the SAS side, for example the `docker/expected/row_counts.csv` reconciliation in the SAS repo.

SAS has no built-in post-run check for these macros. The closest SAS checks are:

* the `NOTE: n observations read / written` log lines
* `&syscc` / `&sysinfo`
* a manual PROC COMPARE of the old and new outputs

The validation tasks automate that log review: row counts stand in for the observation NOTEs, and the checksum stands in for PROC COMPARE of the outputs.

---

## 1. `%export_csv` → `dags/export_csv_dag.py`

**SAS source:** `Macro/export_csv.sas`. It is a thin wrapper that validates its parameters with `%parmv` (lines 89–94) and calls `%export_dlm(dbms=csv, ...)` (line 100). The writing logic is in `Macro/export_dlm.sas`. Macros called: `export_dlm`, `parmv`. (`export_rldx` dispatches to this macro and its siblings; only the CSV branch is migrated.)

**Parameters:**

| Parameter | Default | Meaning |
|---|---|---|
| `DATA` | required | Input dataset(s). Multiple names are allowed (`_words=1`), and data set options such as `(where=(...))` are allowed. |
| `PATH` | required | Output file, or an existing directory. A directory gets `<member>.csv` (`export_dlm.sas` line 508). |
| `REPLACE` | `N` | Overwrite an existing file. |
| `LABEL` | `N` | Use variable labels instead of names in the header. |
| `HEADER` | `Y` | Write a header row. |
| `LRECL` | `32767` | Logical record length. |

**How SAS writes the file** (`export_dlm.sas` lines 540–608):

* If the file exists and `REPLACE` is false, SAS prints `WARNING: ... already exists. Specify REPLACE to overwrite. No output created.`, sets `syscc=4` and returns.
* Otherwise a `DATA _NULL_` step runs `file &path dsd dlm="," lrecl=&lrecl`, then `set &data`, then `put (_all_)(:)`.
* The header is written by `if _n_ eq 1 then link header`. It loops `call vnext` and writes `vlabelx(_name_)` or `_name_`.
* DSD quotes a field only if it contains the delimiter or a quote, and doubles embedded quotes.
* Numerics print with their format, or `BEST12.` when they have none. Missing numerics print as `.` (the `MISSING=` option). Missing or blank characters print as nothing.

**Airflow replacement:**

* The `export_csv` task reads `data` (a list of specs is concatenated, like `SET A B`), applies the optional `where`, and calls `sas_etl.export_csv.export_csv()`.
* The output uses `csv.writer` with `QUOTE_MINIMAL` (the same quoting as DSD) and `\n` line endings.
* Integral values print without `.0`. Other numerics are formatted by `sas_best()`, which emulates `BEST12.`. Use `numeric_format: "raw"` to keep full precision.
* Missing numerics print as `missing_numeric` (default `.`).
* A record longer than `lrecl` fails the task, where SAS would wrap or truncate it.
* An existing file with `replace=N` raises `AirflowSkipException`. The run ends as *skipped* rather than failed, which matches SAS's warning-not-error.
* `delimiter` is exposed for `%export_dlm`-style use. `%export_csv` itself always uses a comma.
* **The DAG defaults to `replace: "Y"`** so that reruns work. The macro defaults to `N`.

**Validation (`validate_export`):**

* The input was fully read: the record count in the source equals the rows the transform read (when there is no `where`).
* The output file's MD5 is unchanged since the transform wrote it.
* The header row matches the column names, or the labels.
* The number of data records equals the number of input rows.
* The output rows, as a sorted multiset, equal the input rendered independently with the same formatting rules. Every row is written exactly once.
* It returns an MD5 over the sorted output rows for comparison with a SAS-generated file.

**Gaps and assumptions:**

* SAS formats (`DATE9.`, `COMMA12.2`, user formats) are not stored in CSV/SQL sources. Values are written as stored. Dates in the sample data are already `DATE9.` text.
* Labels come from config `labels`, because CSV has no label metadata.
* An empty input dataset produces an empty file with no header. This matches SAS, where `_n_ eq 1` is never reached. Header names are written as-is; SAS's `$32` `_NAME_` length cap is not applied.
* `FILEREF` targets and hex delimiters (`'A7'x`) are not supported. Pass the actual character as `delimiter`.

---

## 2. `%subset_data` → `dags/subset_data_dag.py`

**SAS source:** `Macro/subset_data.sas`. Macros called: `parmv`.

**Parameters:** `DATA` (required), `OUT` (required; the output dataset name, used as given), `WHERE`, `IF`, `FIRSTOBS`, `LASTOBS` (positive integers), `OBS`, `KEEP`, `DROP`, `RENAME`.

**What the SAS macro does** (lines 145–205). It generates one data step:

```sas
data &out;
  set &data(firstobs=&firstobs obs=&lastobs rename=(&rename));
  if <obs ranges>;   /* "1-5 or 11-15" -> if (1 le _N_ le 5) or (11 le _N_ le 15) */
  where &where;
  if &if;
  keep &keep;
  drop &drop;
run;
```

Order of evaluation:

1. `RENAME` is an input data set option, so `WHERE`, `IF`, `KEEP` and `DROP` all use the **new** names. The macro header says this at line 101.
2. `WHERE` filters rows before they enter the PDV. `FIRSTOBS`/`OBS=` count physical rows *after* the WHERE filter.
3. `OBS` ranges test `_N_`, the iteration counter after WHERE and FIRSTOBS.
4. The subsetting `IF` runs after that.
5. Usage example 3 uses `call missing(of _all_)` to blank out records. The macro does not delete all-missing records itself; `drop_all_missing_rows: true` is an explicit opt-in for that pattern.

**Airflow replacement:** `sas_etl.subset.subset_data()` runs the same steps in the same order: rename → WHERE → FIRSTOBS/LASTOBS → OBS ranges → IF → (optional all-missing drop) → KEEP → DROP.

* WHERE/IF expressions are translated by `sas_etl.sas_expr.sas_to_pandas()`. It handles `= ^= ~= eq ne gt ge lt le`, `and/or/not`, `in (...)` and quoted literals, and evaluates with `DataFrame.query/eval`. Native pandas syntax also works.
* KEEP/DROP support SAS variable lists: `A B`, `x1-x3`, `prefix:` and `_numeric_`/`_character_`/`_all_`. Name ranges such as `A--C` follow column order.
* Variable names are matched case-insensitively.
* The output is written to `out` (a CSV path or SQL table), replacing any existing output.

**Validation (`validate_subset`):**

* The input was fully read: the record count in the source equals the rows read.
* The output re-read from storage has the reported row count and columns. For CSV, the on-disk record count is checked too.
* Output rows ≤ input rows.
* The output checksum matches the transform's checksum.
* **Every output row exists in the renamed and projected input** (multiset containment). This proves the subset only selected rows and did not change values.
* It reports `rows_removed`. It cannot check the number against an expected figure unless you set `expected_row_count`.

**Gaps and assumptions:**

* SAS functions in WHERE/IF (`substr`, `upcase`, `missing`, `between`, `contains`, `=:`) are **not** translated. Rewrite them in pandas query syntax. An untranslatable expression fails the task; it is never silently ignored.
* SAS missing semantics differ from pandas:
  * In SAS, missing numerics sort *below* every number, so `x < 5` is true for missing. In pandas, `NaN < 5` is false.
  * Missing characters equal `""` in SAS but are `NaN` in pandas.
  * Write `x.isna()` / `x.notna()` explicitly where that matters.
* SAS would raise an error for a WHERE that mentions a dropped variable. Here KEEP/DROP run last, so filters can use any column. This is the same as SAS, because SAS applies KEEP/DROP at output.

---

## 3. `%compare` → `dags/compare_dag.py`

**SAS source:** `Macro/compare.sas` (SAS 9.1.3, "PROC COMPARE either two datasets or two libraries"). Macros called: `parmv`. It also uses `%varexist` without declaring it.

**Parameters** (lines 200–242):

| Parameter | Default | Meaning |
|---|---|---|
| `BASE`, `COMP` | required | Both datasets or both librefs. A mix is a `parmv` error (line 268). |
| `BY` | none | Key variables, or a metadata dataset (first column member name, second column BY list). |
| `FILTER` | none | Regex on base member names (library mode). |
| `CHECKOBS` | `0` | Number of "records not in both" rows to print. Blank or `MAX` prints all. |
| `MAXPRINT` | `50,1000` | Per-variable and total difference listing limits. |
| `CRITERION` | `.000001` | Fuzz for non-EXACT methods. |
| `METHOD` | `EXACT` | `ABSOLUTE`, `EXACT`, `PERCENT` or `RELATIVE`. |

**What the SAS macro does:**

* **Library mode** (lines 282–386): builds a `dictionary.tables` full outer join of both libraries' members, with `matched` = `MATCHED` / `NO MATCH`, the observation counts, and an `obsdiff="<<<"` flag when the counts differ. It prints that inventory, then calls `%compare` recursively for each matched member (filtered by `FILTER`).
* **Dataset mode** (lines 388–515):
  * Resolves BY from the metadata dataset when one is given.
  * With BY: sorts both inputs by the key (dropping `loaddttm`), merges them, and prints the key values found in only one input ("BASE record" / "COMP record", limited by `CHECKOBS`). It then runs `proc compare ... listbasevar listcompvar warning maxprint= method= [criterion=]; id &by;`.
  * Without BY, PROC COMPARE matches observations by position.
* Mismatches are reported only in the listing and in `&sysinfo`. The macro never fails the job.

**Airflow replacement:** `sas_etl.compare.run_compare()`. Dispatch is the same as SAS: two directories mean a library comparison, two files or tables mean a dataset comparison, and a mix raises `ParameterError`. `compare_datasets()` replaces PROC COMPARE with a pandas `merge`:

* **BY mode:** stable sort on the key, then `merge(..., how="outer", indicator=True)`. `left_only`/`right_only` give the "records not in both" listing and the observation summary. Duplicate keys are numbered within each key so they pair up in order, like PROC COMPARE's ID handling (which warns about duplicates).
* **Positional mode:** rows are paired by position. Extra rows in the longer input count as base-only or compare-only.
* **Column presence:** `LISTBASEVAR`/`LISTCOMPVAR` become `base_only_variables`/`comp_only_variables`. A column that is numeric on one side and character on the other is listed in `type_conflicts` and not value-compared (PROC COMPARE reports these as conflicting types).
* **Values:** numerics use `numeric_equal()`:
  * `EXACT`: `b == c`
  * `ABSOLUTE`: `|b−c| ≤ crit`
  * `RELATIVE`: `|b−c| / ((|b|+|c|)/2) ≤ crit`
  * `PERCENT`: `100·|b−c|/|b| ≤ crit`

  Characters use `char_equal()`, which ignores trailing blanks as SAS does. Missing equals missing.
* **Report:**
  * a per-variable unequal count with MaxDiff
  * a MAXPRINT-limited listing of differences (base value, compare value, diff, % diff)
  * the observation summary
  * a `sysinfo` bitmask using the PROC COMPARE `SYSINFO` bit values: 64 base has observations not in compare, 128 compare has observations not in base, 1024 base has variables not in compare, 2048 compare has variables not in base, 4096 unequal values, 8192 conflicting types, 16384 BY variables do not match. Library mode ORs the member bits together and also sets 64/128 when a member exists in only one library. The attribute bits (labels, formats, lengths) are not computed, because CSV/SQL sources do not carry those attributes.

  The bundled sample gives `6336` = `4096+2048+128+64` for `CUST_ACCOUNTS`: two unequal values, the extra `RISK_FLAG` column, one compare-only record and one base-only record.

  The text report goes to the task log. The text report and a JSON report are written to `out_dir` as `compare_report.txt` and `compare_report.json`; set `out_dir` to `""` to log only.
* `fail_on_differences: "Y"` makes validation fail when the inputs differ. The default `N` keeps the macro's report-only behaviour.

**Validation (`validate_compare`):**

* **Both inputs were fully read:** for every input actually compared, the record count in the source (CSV data records, or `SELECT COUNT(*)`) equals the rows read. The input's MD5 is unchanged since the comparison. The number of inputs read equals 2 × the matched members.
* **Counts reconcile:** each dataset report's `base_obs`/`comp_obs` equal the rows read. `obs_in_both + obs_base_only = base_obs` and `obs_in_both + obs_comp_only = comp_obs`.
* **The report was produced:** the `.txt` and `.json` files exist, are not empty, and have the MD5s recorded by the compare task. The JSON `sysinfo` matches the task's return value. The text report covers every compared dataset.

**Gaps and assumptions:**

* The report text is shaped like PROC COMPARE's but is not a byte-for-byte copy of the SAS listing. Automate against the JSON report.
* `FILTER` uses Python `re.search` with `IGNORECASE`. SAS `prxmatch` with `/i` behaves the same for ordinary patterns. The macro's own example `cla*|shoes` relies on regex semantics, not globbing, in both.
* CSV has no types. A column that is all missing in one file but text in the other becomes a type conflict (SAS would know the declared type). Pass `dtype` in the dataset spec to pin types.
* SAS compares numerics as 8-byte doubles, and so does pandas. Values that were rounded when exported to CSV can differ by representation noise, so use `ABSOLUTE`/`RELATIVE` with a criterion for such data.
* Library mode covers `*.csv` files in directories. A SQL "library" (schema) is not enumerated. List the tables as separate dataset pairs or extend `list_members()`.
* Only the `loaddttm` audit column is dropped automatically, as in the macro.

---

## 4. `%dedup_string` → `dags/dedup_string_dag.py`

**SAS sources:** `Macro/dedup_string.sas` and, separately, `Macro/dedup_mstring.sas`. **They are two distinct files and macros.** Both call only `parmv`.

* `%dedup_string(invar=, outvar=, dlm=)` is **data step code**. It deduplicates the tokens of a character *variable* in every row.
* `%dedup_mstring(in=, indlm=, dlm=)` is a **macro function**. It deduplicates the tokens of a macro-variable string at compile time. `guess_pk.sas` calls `%dedup_mstring` to deduplicate candidate key lists. Its logic is the same as `%dedup_string`'s. Its output delimiter defaults to `INDLM` when that is one character, and to a space otherwise.

Only `%dedup_string` operates on data, so only it gets a DAG. `sas_etl.dedup.dedup_tokens()` covers the `%dedup_mstring` logic for any Python caller.

**What `%dedup_string` does** (lines 92–115):

```sas
&outvar = '';
do __i = 1 to countw(__temp, "&dlm");
  __word = scan(__temp, __i, ' ');                       /* note: hard-coded blank */
  if indexw(upcase(&outvar), upcase(__word)) eq 0 then
     &outvar = catx(' ', &outvar, __word);
end;
```

* **It removes tokens, not rows.** It is *not* `PROC SORT NODUPKEY`. The row count never changes, and there is no BY key and no sort.
* **It keeps the first occurrence.** A token is appended only if it has not been seen yet, so the first occurrence survives and later ones are dropped.
* Duplicates are matched **case-insensitively** (`upcase` on both sides), but the **first spelling is kept**: `"CC cc CC"` becomes `"CC"`, and `"b A a"` becomes `"b A"`.
* Token order is preserved, and the result is rebuilt with single blanks (`catx(' ', ...)`).
* `OUTVAR` defaults to `INVAR` (in place). `DLM` defaults to a blank.

**Airflow replacement:**

* The `dedup_string` task reads `data`, writes `outvar` (the sample defaults to `PRODUCT_CODES_DEDUP`; leave it out to overwrite `invar`), and writes `out`.
* `dlm` sets the input delimiter characters. Each character is a delimiter, as in SAS `scan`. `out_dlm` sets the output delimiter (default blank, like `catx(' ', ...)`).
* `legacy_space_only: "Y"` reproduces the shipped macro bit for bit (see below).

**Validation (`validate_dedup`):**

* The input was fully read.
* **The row count is unchanged** (input = output): token dedup must never add or drop rows.
* The output checksum matches.
* All other columns are identical row by row, in order.
* For every row, `outvar` equals an independent keep-first recomputation from `invar`.
* No output value still contains a case-insensitive duplicate token.

**Gaps and assumptions:**

* **Bug in the SAS source: `DLM=` is ignored by the tokenizer.** `countw(__temp, "&dlm")` counts with `DLM`, but `scan(__temp, __i, ' ')` always splits on blanks. So `%dedup_string(invar=x, dlm=|)` on `"a|b|a"` gets one blank-delimited token `"a|b|a"` and returns it unchanged. The header example (line 56) suggests `dlm=|` was meant to work.
  * The DAG uses `dlm` as documented by default.
  * Set `legacy_space_only: "Y"` when outputs must match historical SAS results exactly.
* **`indexw` word boundaries:** SAS `indexw` checks against a blank-delimited result. The Python version compares whole tokens through a set, which gives the same answer for blank-delimited data.
* **Missing values:** a missing or blank input gives a missing output (`""` in SAS, written as an empty CSV field).
* SAS truncates `OUTVAR` to its declared length (the length of `INVAR` when deduplicating in place). Python strings have no length limit. The result is never longer than the input, so truncation cannot occur when deduplicating in place.
* **Order dependence:** keep-first depends only on the token order inside each value, not on row order or any sort. The DAG is deterministic for a given input value.

---

## Running and testing

```bash
# unit + DAG-integrity tests inside the Airflow 2.0.0 image
docker run --rm -v "$PWD":/work -w /work --entrypoint bash apache/airflow:2.0.0 -c \
  'pip install -q --user pytest==6.2.5 && airflow db init >/dev/null && python -m pytest -q -p no:cacheprovider tests'

# end-to-end on the bundled sample data (scheduler container of the compose stack)
docker exec airflow_scheduler airflow dags test sas_export_csv 2021-01-01
docker exec airflow_scheduler airflow dags test sas_subset_data 2021-01-01
docker exec airflow_scheduler airflow dags test sas_compare 2021-01-01
docker exec airflow_scheduler airflow dags test sas_dedup_string 2021-01-01
```

Sample data comes from the SAS repo's `Data/csv/oracle_dw`. The extra files were derived from it:

* `compare/comp` has deliberate value, record and column differences.
* `compare/keys.csv` is the BY metadata.
* `dedup/CUSTOMER_PRODUCTS.csv` holds per-customer product-code lists with injected mixed-case duplicates.
