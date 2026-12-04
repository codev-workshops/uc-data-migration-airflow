"""Python equivalent of %compare (Macro/compare.sas): PROC COMPARE of two
datasets or of two libraries.

Dataset mode (BASE=/COMP= are datasets):

* With BY=: drop ``loaddttm``, sort both by the BY variables, list key values
  found in only one dataset (the macro's ``workspde.check`` dataset), then
  ``proc compare ... listbasevar listcompvar warning; id &by;``.
* Without BY=: rows are matched by position; rows past the end of the
  shorter dataset are the "records not in both datasets".

Library mode (BASE=/COMP= are librefs, here directories of CSV files): build
the "Library comparison report" (full outer join of member names, optional
case-insensitive FILTER= regex on the base member name, ``<<<`` when the
observation counts differ), then compare every like-named member.

The result mirrors PROC COMPARE output sections and its &SYSINFO return code.
"""

import json
import logging
import os
import re

import numpy as np
import pandas as pd

from sas_etl.io import count_records, dataset_name, is_missing, read_dataset
from sas_etl.params import ParameterError, one_of

log = logging.getLogger(__name__)

METHODS = ("ABSOLUTE", "EXACT", "PERCENT", "RELATIVE")

# PROC COMPARE &SYSINFO bits that this implementation can detect.
SYSINFO_BITS = {
    "BASEOBS": 64,     # base data set has observation not in comparison
    "COMPOBS": 128,    # comparison data set has observation not in base
    "BASEVAR": 1024,   # base data set has variable not in comparison
    "COMPVAR": 2048,   # comparison data set has variable not in base
    "VALUE": 4096,     # a value comparison was unequal
    "TYPE": 8192,      # conflicting variable types
    "BYVAR": 16384,    # BY variables do not match
}


def parse_by(by):
    if by is None:
        return []
    if isinstance(by, (list, tuple)):
        return [str(b) for b in by if str(b).strip()]
    return str(by).split()


def parse_maxprint(maxprint):
    if isinstance(maxprint, (list, tuple)):
        values = [int(v) for v in maxprint]
    else:
        values = [int(v) for v in re.split(r"[,\s]+", str(maxprint).strip()) if v]
    if len(values) == 1:
        values.append(max(values[0], 500))
    return values[0], values[1]


def _is_numeric(series):
    return series.dtype.kind in "iufb"


def _resolve(columns, name):
    for col in columns:
        if str(col).upper() == str(name).upper():
            return col
    return None


def numeric_equal(base, comp, method="EXACT", criterion=1e-6):
    """Vectorised PROC COMPARE METHOD= equality for numeric arrays."""
    b = pd.to_numeric(pd.Series(base), errors="coerce").to_numpy(dtype=float)
    c = pd.to_numeric(pd.Series(comp), errors="coerce").to_numpy(dtype=float)
    both_missing = np.isnan(b) & np.isnan(c)
    one_missing = np.isnan(b) ^ np.isnan(c)
    with np.errstate(divide="ignore", invalid="ignore"):
        diff = np.abs(b - c)
        if method == "EXACT":
            equal = b == c
        elif method == "ABSOLUTE":
            equal = diff <= criterion
        elif method == "RELATIVE":
            denom = (np.abs(b) + np.abs(c)) / 2.0
            equal = np.where(denom == 0, diff == 0, diff / denom <= criterion)
        elif method == "PERCENT":
            equal = np.where(b == 0, c == 0, 100.0 * diff / np.abs(b) <= criterion)
        else:
            raise ParameterError("METHOD={} is invalid".format(method))
    return np.where(both_missing, True, np.where(one_missing, False, equal))


def char_equal(base, comp):
    """Character equality ignoring trailing blanks; missing == missing."""
    out = []
    for b, c in zip(base, comp):
        bm, cm = is_missing(b), is_missing(c)
        out.append(bm and cm or (not bm and not cm and str(b).rstrip() == str(c).rstrip()))
    return np.array(out, dtype=bool)


def _sort_by(df, by):
    return df.sort_values(by, kind="mergesort", na_position="first").reset_index(drop=True)


def _key_tuples(df, by):
    return [tuple(r) for r in df[by].astype(object).where(df[by].notna(), None).values.tolist()]


def _jsonable(value):
    if is_missing(value):
        return None
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return float(value)
    if isinstance(value, (np.bool_,)):
        return bool(value)
    return value


def compare_datasets(
    base,
    comp,
    base_name="BASE",
    comp_name="COMP",
    by=None,
    method="EXACT",
    criterion=1e-6,
    maxprint=(50, 1000),
    checkobs=0,
):
    """Compare two DataFrames like %compare(base=, comp=, by=) and return a report dict."""
    method = one_of("METHOD", method, METHODS)
    criterion = float(criterion)
    per_var_max, total_max = parse_maxprint(maxprint)
    by_names = parse_by(by)
    sysinfo = 0
    notes = []

    base = base.copy()
    comp = comp.copy()
    # SAS variable names are case-insensitive: align comp names to base names.
    base_names = {str(c).upper(): c for c in base.columns}
    comp = comp.rename(columns={c: base_names[str(c).upper()] for c in comp.columns
                                if str(c).upper() in base_names})
    base_by, comp_by = [], []
    if by_names:
        for name in by_names:
            b, c = _resolve(base.columns, name), _resolve(comp.columns, name)
            if b is None or c is None:
                raise ParameterError(
                    "BY variable {} not found in {}".format(name, base_name if b is None else comp_name)
                )
            base_by.append(b)
            comp_by.append(c)
        # proc sort ... out=workspde._base_ (drop=loaddttm)
        for frame in (base, comp):
            col = _resolve(frame.columns, "loaddttm")
            if col is not None:
                frame.drop(columns=[col], inplace=True)
        base = _sort_by(base, base_by)
        comp = _sort_by(comp, base_by)
        for name, frame in ((base_name, base), (comp_name, comp)):
            if frame.duplicated(base_by).any():
                notes.append(
                    "WARNING: The data set {} contains {} duplicate observations at ID values "
                    "(BY variables do not uniquely identify a record); duplicates are matched "
                    "in sequence.".format(name, int(frame.duplicated(base_by).sum()))
                )

    # ---- records not in both datasets (workspde.check) --------------------
    if base_by:
        base_keys, comp_keys = _key_tuples(base, base_by), _key_tuples(comp, base_by)
        comp_set, base_set = set(comp_keys), set(base_keys)
        check_rows = [("BASE record",) + k for k in base_keys if k not in comp_set]
        check_rows += [("COMP record",) + k for k in comp_keys if k not in base_set]
        check = pd.DataFrame(check_rows, columns=["in"] + base_by)
        if len(check):
            check = check.sort_values(base_by, kind="mergesort", na_position="first")
    else:
        n = min(len(base), len(comp))
        check_rows = [("BASE record", i + 1) for i in range(n, len(base))]
        check_rows += [("COMP record", i + 1) for i in range(n, len(comp))]
        check = pd.DataFrame(check_rows, columns=["in", "obs"])

    # ---- variables ---------------------------------------------------------
    comp_lookup = {str(c).upper(): c for c in comp.columns}
    base_upper = {str(c).upper() for c in base.columns}
    common, base_only, type_conflicts = [], [], []
    for col in base.columns:
        other = comp_lookup.get(str(col).upper())
        if other is None:
            base_only.append(str(col))
        elif _is_numeric(base[col]) != _is_numeric(comp[other]):
            # an all-missing column has no reliable type in a CSV; treat as compatible
            if base[col].isna().all() or comp[other].isna().all():
                common.append((col, other))
            else:
                type_conflicts.append({
                    "variable": str(col),
                    "base_type": "Num" if _is_numeric(base[col]) else "Char",
                    "comp_type": "Num" if _is_numeric(comp[other]) else "Char",
                })
        else:
            common.append((col, other))
    comp_only = [str(c) for c in comp.columns if str(c).upper() not in base_upper]
    if base_only:
        sysinfo |= SYSINFO_BITS["BASEVAR"]
    if comp_only:
        sysinfo |= SYSINFO_BITS["COMPVAR"]
    if type_conflicts:
        sysinfo |= SYSINFO_BITS["TYPE"]

    # ---- observation matching (ID statement or position) -------------------
    if base_by:
        b = base.assign(__occ=base.groupby(base_by, dropna=False).cumcount())
        c = comp.assign(__occ=comp.groupby(base_by, dropna=False).cumcount())
        keys = base_by + ["__occ"]
        merged = b.merge(c, on=keys, how="outer", suffixes=("__b", "__c"), indicator=True)
        merged = merged.sort_values(keys, kind="mergesort", na_position="first")
    else:
        n = min(len(base), len(comp))
        b = base.add_suffix("__b").iloc[:n].reset_index(drop=True)
        c = comp.add_suffix("__c").iloc[:n].reset_index(drop=True)
        merged = pd.concat([b, c], axis=1)
        merged["_merge"] = "both"
        merged["__obs"] = range(1, n + 1)
    matched = merged[merged["_merge"] == "both"].reset_index(drop=True)
    n_base_only = int(len(base) - len(matched))
    n_comp_only = int(len(comp) - len(matched))
    if n_base_only:
        sysinfo |= SYSINFO_BITS["BASEOBS"]
    if n_comp_only:
        sysinfo |= SYSINFO_BITS["COMPOBS"]

    def column(frame_col, suffix):
        name = "{}{}".format(frame_col, suffix)
        return matched[name] if name in matched.columns else matched[frame_col]

    # ---- values ------------------------------------------------------------
    by_upper = {str(x).upper() for x in base_by}
    variables, details = [], []
    unequal_rows = np.zeros(len(matched), dtype=bool)
    total_printed = 0
    for base_col, comp_col in common:
        if str(base_col).upper() in by_upper:
            continue
        bvals = column(base_col, "__b")
        cvals = column(comp_col, "__c")
        numeric = _is_numeric(base[base_col]) or _is_numeric(comp[comp_col])
        if numeric:
            equal = numeric_equal(bvals, cvals, method, criterion)
        else:
            equal = char_equal(bvals.tolist(), cvals.tolist())
        unequal = ~equal
        unequal_rows |= unequal
        n_unequal = int(unequal.sum())
        info = {"variable": str(base_col), "type": "Num" if numeric else "Char", "n_unequal": n_unequal}
        if numeric and n_unequal:
            diffs = (pd.to_numeric(cvals, errors="coerce") - pd.to_numeric(bvals, errors="coerce"))[unequal]
            info["max_abs_diff"] = _jsonable(diffs.abs().max())
        variables.append(info)
        printed = 0
        for idx in np.flatnonzero(unequal):
            if printed >= per_var_max or total_printed >= total_max:
                break
            row = matched.iloc[idx]
            ident = {str(k): _jsonable(row[k]) for k in base_by} if base_by else {"obs": int(row["__obs"])}
            item = {
                "variable": str(base_col), "id": ident,
                "base": _jsonable(row["{}__b".format(base_col)] if "{}__b".format(base_col) in row else row[base_col]),
                "compare": _jsonable(row["{}__c".format(comp_col)] if "{}__c".format(comp_col) in row else row[comp_col]),
            }
            if numeric and item["base"] is not None and item["compare"] is not None:
                item["diff"] = float(item["compare"]) - float(item["base"])
                if float(item["base"]) != 0:
                    item["pct_diff"] = 100.0 * item["diff"] / abs(float(item["base"]))
            details.append(item)
            printed += 1
            total_printed += 1
    n_values_unequal = sum(v["n_unequal"] for v in variables)
    if n_values_unequal:
        sysinfo |= SYSINFO_BITS["VALUE"]

    identical = sysinfo == 0
    if identical:
        notes.append("NOTE: No unequal values were found. All values compared are exactly equal.")
    else:
        notes.append("WARNING: Data set {} differs from {} (SYSINFO={}).".format(comp_name, base_name, sysinfo))

    check_records = check.astype(object).where(check.notna(), None).to_dict("records")
    if checkobs not in (None, "", "MAX", "max"):
        check_listing = check_records[: int(checkobs)]
    else:
        check_listing = check_records

    return {
        "base": base_name,
        "compare": comp_name,
        "by": [str(x) for x in base_by],
        "method": method,
        "criterion": criterion if method != "EXACT" else None,
        "base_obs": int(len(base)),
        "comp_obs": int(len(comp)),
        "obs_in_both": int(len(matched)),
        "obs_base_only": n_base_only,
        "obs_comp_only": n_comp_only,
        "records_not_in_both": int(len(check)),
        "check_listing": [{k: _jsonable(v) for k, v in r.items()} for r in check_listing],
        "base_only_variables": base_only,
        "comp_only_variables": comp_only,
        "type_conflicts": type_conflicts,
        "variables_compared": len(variables),
        "variables_with_unequal_values": sum(1 for v in variables if v["n_unequal"]),
        "obs_with_unequal_values": int(unequal_rows.sum()),
        "values_unequal": n_values_unequal,
        "variable_summary": variables,
        "differences": details,
        "sysinfo": sysinfo,
        "identical": identical,
        "notes": notes,
    }


def list_members(library):
    """CSV members of a library directory: {MEMNAME: path}."""
    if not os.path.isdir(library):
        raise ParameterError("Either {} is not allocated or does not exist".format(library))
    members = {}
    for name in sorted(os.listdir(library)):
        if name.lower().endswith(".csv"):
            members[os.path.splitext(name)[0].upper()] = os.path.join(library, name)
    return members


def library_report(base_lib, comp_lib, filter=None):
    """The macro's ``workspde.compare_libraries`` table."""
    base_members, comp_members = list_members(base_lib), list_members(comp_lib)
    pattern = re.compile(filter, re.IGNORECASE) if filter else None
    rows = []
    for memname in sorted(set(base_members) | set(comp_members)):
        in_base, in_comp = memname in base_members, memname in comp_members
        # where prxmatch("/&filter/io", base.memname): comp-only members have no
        # base.memname, so a FILTER= drops them, exactly as in the macro.
        if pattern is not None and not (in_base and pattern.search(memname)):
            continue
        base_nobs = count_records(base_members[memname]) if in_base else None
        comp_nobs = count_records(comp_members[memname]) if in_comp else None
        rows.append({
            "in_base": int(in_base),
            "in_comp": int(in_comp),
            "matched": "MATCHED" if in_base and in_comp else "NO MATCH",
            "base_libname": os.path.basename(os.path.normpath(base_lib)) if in_base else None,
            "base_memname": memname if in_base else None,
            "base_nobs": base_nobs,
            "base_path": base_members.get(memname),
            "comp_libname": os.path.basename(os.path.normpath(comp_lib)) if in_comp else None,
            "comp_memname": memname if in_comp else None,
            "comp_nobs": comp_nobs,
            "comp_path": comp_members.get(memname),
            "obsdiff": "<<<" if base_nobs != comp_nobs else "",
        })
    rows.sort(key=lambda r: (r["matched"], r["base_memname"] is not None, r["base_memname"] or ""))
    return rows


def by_for_member(by, memname):
    """BY= may be a variable list or a keys mapping {memname: "k1 k2"} (keys dataset)."""
    if isinstance(by, dict):
        for key, value in by.items():
            if str(key).upper() == memname.upper():
                return parse_by(value)
        return []
    return parse_by(by)


def load_keys_file(path):
    """Read a keys CSV (memname, keys) like the macro's BY= metadata dataset."""
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    if df.shape[1] < 2:
        raise ParameterError("keys dataset {} needs memname and keys columns".format(path))
    keys_col = df.columns[1]  # the macro reads the 2nd variable of the keys dataset
    return {str(r[df.columns[0]]).strip(): str(r[keys_col]).strip() for _, r in df.iterrows()}


# ---- text rendering ----------------------------------------------------------

def _table(headers, rows):
    rows = [["" if v is None else str(v) for v in r] for r in rows]
    widths = [max([len(h)] + [len(r[i]) for r in rows]) for i, h in enumerate(headers)]
    line = "  ".join(h.ljust(w) for h, w in zip(headers, widths))
    sep = "  ".join("-" * w for w in widths)
    body = ["  ".join(v.ljust(w) for v, w in zip(r, widths)) for r in rows]
    return [line, sep] + body


def render_dataset_report(report):
    out = ["Comparison of {} (base) to {} (compare) datasets".format(report["base"], report["compare"]), ""]
    out.append("Records not in both datasets")
    if report["records_not_in_both"]:
        out.append("There are {} records that are not shared between the {} and {} datasets".format(
            report["records_not_in_both"], report["base"], report["compare"]))
        if report["check_listing"]:
            headers = list(report["check_listing"][0].keys())
            out += _table(headers, [[r[h] for h in headers] for r in report["check_listing"]])
    else:
        out.append("(none)")
    out += ["", "Variables Summary",
            "  Variables in {} only: {}".format(report["base"], " ".join(report["base_only_variables"]) or "(none)"),
            "  Variables in {} only: {}".format(report["compare"], " ".join(report["comp_only_variables"]) or "(none)")]
    for conflict in report["type_conflicts"]:
        out.append("  Conflicting type: {} (base {}, compare {})".format(
            conflict["variable"], conflict["base_type"], conflict["comp_type"]))
    out += ["", "Observation Summary",
            "  Observations in {}: {}".format(report["base"], report["base_obs"]),
            "  Observations in {}: {}".format(report["compare"], report["comp_obs"]),
            "  Observations in both: {}".format(report["obs_in_both"]),
            "  Observations in {} only: {}".format(report["base"], report["obs_base_only"]),
            "  Observations in {} only: {}".format(report["compare"], report["obs_comp_only"]),
            "  Observations with some compared variables unequal: {}".format(report["obs_with_unequal_values"]),
            "", "Values Comparison Summary",
            "  Variables compared: {}  with unequal values: {}  unequal values: {}".format(
                report["variables_compared"], report["variables_with_unequal_values"], report["values_unequal"])]
    unequal_vars = [v for v in report["variable_summary"] if v["n_unequal"]]
    if unequal_vars:
        out += _table(["Variable", "Type", "# Unequal", "MaxDiff"],
                      [[v["variable"], v["type"], v["n_unequal"], v.get("max_abs_diff", "")] for v in unequal_vars])
    if report["differences"]:
        out += ["", "Value Comparison Results (MAXPRINT-limited)"]
        out += _table(["Variable", "Id", "Base", "Compare", "Diff", "% Diff"], [
            [d["variable"], json.dumps(d["id"]), d["base"], d["compare"],
             d.get("diff", ""), "" if "pct_diff" not in d else "{:.4f}".format(d["pct_diff"])]
            for d in report["differences"]])
    out += [""] + report["notes"]
    return out


def render_library_report(base_lib, comp_lib, rows):
    out = ["Library comparison report between {} and {} libraries".format(base_lib, comp_lib)]
    out += _table(
        ["Base", "Compare", "Matched?", "Libname", "Memname", "# of Obs",
         "Libname", "Memname", "# of Obs", "Obs Diff?"],
        [[r["in_base"], r["in_comp"], r["matched"], r["base_libname"], r["base_memname"], r["base_nobs"],
          r["comp_libname"], r["comp_memname"], r["comp_nobs"], r["obsdiff"]] for r in rows])
    return out


def run_compare(base, comp, by=None, filter=None, method="EXACT", criterion=1e-6,
                maxprint=(50, 1000), checkobs=0, read_options=None):
    """Top-level %compare: dispatch on dataset vs library and return (report, text_lines).

    ``base``/``comp`` are dataset specs (see sas_etl.io) or library directories.
    """
    read_options = read_options or {}
    if isinstance(by, str) and by.lower().endswith(".csv") and os.path.isfile(by):
        by = load_keys_file(by)

    def is_library(spec):
        return isinstance(spec, str) and os.path.isdir(spec)

    base_lib, comp_lib = is_library(base), is_library(comp)
    if base_lib != comp_lib:
        raise ParameterError(
            "Both the BASE parameter ({}) and COMPARE parameter ({}) must be the same type".format(
                "LIB" if base_lib else "DATA", "LIB" if comp_lib else "DATA"))

    inputs_read = []

    def load(spec):
        if isinstance(spec, str):
            spec = dict(read_options, type="csv", path=spec)
        df = read_dataset(spec)
        inputs_read.append({"spec": spec, "name": dataset_name(spec), "rows_read": int(len(df))})
        return df, spec

    if base_lib:
        rows = library_report(base, comp, filter)
        text = render_library_report(base, comp, rows)
        datasets = []
        for row in rows:
            if row["matched"] != "MATCHED":
                continue
            bdf, _ = load(row["base_path"])
            cdf, _ = load(row["comp_path"])
            rep = compare_datasets(
                bdf, cdf, "{}.{}".format(row["base_libname"], row["base_memname"]),
                "{}.{}".format(row["comp_libname"], row["comp_memname"]),
                by=by_for_member(by, row["base_memname"]), method=method, criterion=criterion,
                maxprint=maxprint, checkobs=checkobs)
            datasets.append(rep)
            text += ["", "=" * 78] + render_dataset_report(rep)
        sysinfo = 0
        for rep in datasets:
            sysinfo |= rep["sysinfo"]
        if any(r["matched"] != "MATCHED" for r in rows):
            sysinfo |= SYSINFO_BITS["BASEOBS"] if any(r["in_base"] and not r["in_comp"] for r in rows) else 0
            sysinfo |= SYSINFO_BITS["COMPOBS"] if any(r["in_comp"] and not r["in_base"] for r in rows) else 0
        report = {"type": "LIB", "base": base, "compare": comp, "filter": filter,
                  "libraries": rows, "datasets": datasets, "sysinfo": sysinfo,
                  "identical": sysinfo == 0 and all(r["matched"] == "MATCHED" for r in rows)}
    else:
        bdf, bspec = load(base)
        cdf, cspec = load(comp)
        member = dataset_name(bspec)
        rep = compare_datasets(bdf, cdf, dataset_name(bspec), dataset_name(cspec),
                               by=by_for_member(by, member), method=method, criterion=criterion,
                               maxprint=maxprint, checkobs=checkobs)
        text = render_dataset_report(rep)
        report = {"type": "DATA", "datasets": [rep], "sysinfo": rep["sysinfo"], "identical": rep["identical"]}
    report["inputs_read"] = inputs_read
    return report, text
