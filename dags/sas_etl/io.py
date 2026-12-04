"""Reading and writing datasets: the stand-in for SAS librefs and datasets.

A *dataset spec* is either a CSV path string or a dict:

* ``{"type": "csv", "path": "/data/in.csv", "dtype": {"ID": "str"}}``
* ``{"type": "sql", "conn_id": "postgres_default", "table": "schema.table"}``
* ``{"type": "sql", "conn_id": "postgres_default", "sql": "select ..."}``

SQL access goes through the Airflow connection's hook, so any connection type
whose hook implements ``get_pandas_df`` / ``get_sqlalchemy_engine`` works.
"""

import csv
import hashlib
import math
import numbers
import os

import pandas as pd


def normalize_spec(spec):
    if isinstance(spec, str):
        return {"type": "csv", "path": spec}
    if not isinstance(spec, dict):
        raise ValueError("dataset spec must be a path or a dict, got {!r}".format(spec))
    spec = dict(spec)
    spec.setdefault("type", "csv")
    spec["type"] = spec["type"].lower()
    if spec["type"] not in ("csv", "sql"):
        raise ValueError("unsupported dataset type {!r}".format(spec["type"]))
    if spec["type"] == "csv" and not spec.get("path"):
        raise ValueError("csv dataset spec needs a path: {!r}".format(spec))
    if spec["type"] == "sql" and not (spec.get("conn_id") and (spec.get("table") or spec.get("sql"))):
        raise ValueError("sql dataset spec needs conn_id and table or sql: {!r}".format(spec))
    return spec


def dataset_name(spec):
    """SAS member name of a dataset spec (file stem or table name)."""
    spec = normalize_spec(spec)
    if spec.get("name"):
        return spec["name"]
    if spec["type"] == "csv":
        return os.path.splitext(os.path.basename(spec["path"]))[0]
    if spec.get("table"):
        return spec["table"].split(".")[-1]
    return "query"


def _hook(conn_id):
    from airflow.hooks.base import BaseHook

    return BaseHook.get_connection(conn_id).get_hook()


def read_dataset(spec):
    """Read a dataset spec into a DataFrame. Empty CSV fields become missing (NaN)."""
    spec = normalize_spec(spec)
    if spec["type"] == "csv":
        return pd.read_csv(
            spec["path"],
            dtype=spec.get("dtype"),
            sep=spec.get("delimiter", ","),
            encoding=spec.get("encoding", "utf-8"),
            keep_default_na=False,
            na_values=[""],
            float_precision="round_trip",
        )
    sql = spec.get("sql") or "SELECT * FROM {}".format(spec["table"])
    return _hook(spec["conn_id"]).get_pandas_df(sql)


def count_records(spec):
    """Count data records independently of pandas (csv module / SELECT COUNT(*))."""
    spec = normalize_spec(spec)
    if spec["type"] == "csv":
        with open(spec["path"], newline="", encoding=spec.get("encoding", "utf-8")) as handle:
            rows = [row for row in csv.reader(handle, delimiter=spec.get("delimiter", ",")) if row]
        return max(len(rows) - 1, 0)
    if spec.get("table"):
        sql = "SELECT COUNT(*) FROM {}".format(spec["table"])
    else:
        sql = "SELECT COUNT(*) FROM ({}) q".format(spec["sql"])
    return int(_hook(spec["conn_id"]).get_first(sql)[0])


def sas_numeric_columns(df):
    """Cast float columns holding only whole numbers to nullable Int64.

    SAS stores every number as a double and prints 14, not 14.0; pandas turns an
    integer column with a missing value into float64. Casting back keeps CSV
    output free of spurious ``.0`` suffixes.
    """
    out = df.copy()
    for col in out.columns:
        series = out[col]
        if series.dtype.kind == "f":
            values = series.dropna()
            if len(values) and (values == values.round()).all() and values.abs().max() < 2 ** 53:
                out[col] = series.astype("Int64")
    return out


def write_dataset(df, spec):
    """Write a DataFrame to a dataset spec, replacing it (SAS ``data out;`` semantics)."""
    spec = normalize_spec(spec)
    if spec["type"] == "csv":
        directory = os.path.dirname(os.path.abspath(spec["path"]))
        os.makedirs(directory, exist_ok=True)
        sas_numeric_columns(df).to_csv(
            spec["path"], index=False, sep=spec.get("delimiter", ","), na_rep="",
            encoding=spec.get("encoding", "utf-8"),
        )
        return
    if not spec.get("table"):
        raise ValueError("sql output spec needs a table: {!r}".format(spec))
    schema, _, table = spec["table"].rpartition(".")
    engine = _hook(spec["conn_id"]).get_sqlalchemy_engine()
    df.to_sql(
        table, engine, schema=schema or None, if_exists=spec.get("if_exists", "replace"),
        index=False,
    )


def file_md5(path):
    digest = hashlib.md5()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def is_missing(value):
    if value is None or value is pd.NA:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    return isinstance(value, str) and value.strip() == ""


def canonical_value(value):
    """Type-insensitive text form so 14, 14.0 and "14" hash the same.

    Non-integer numbers use 15 significant digits (the precision SAS guarantees
    for doubles), so CSV parser rounding noise does not change a checksum.
    Character values are right-trimmed because SAS pads character variables
    with blanks and ignores trailing blanks in comparisons.
    """
    if is_missing(value):
        return ""
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, numbers.Integral):
        return str(int(value))
    if isinstance(value, float):
        if value.is_integer() and abs(value) < 2 ** 53:
            return str(int(value))
        return format(value, ".15g")
    text = str(value).rstrip()
    try:
        number = float(text)
    except ValueError:
        return text
    if math.isinf(number) or math.isnan(number):
        return text
    if number.is_integer() and abs(number) < 2 ** 53 and _looks_numeric(text):
        return str(int(number))
    if _looks_numeric(text):
        return format(number, ".15g")
    return text


def _looks_numeric(text):
    stripped = text.strip()
    if not stripped:
        return False
    # Keep identifiers with leading zeros (e.g. "007") as text.
    body = stripped.lstrip("+-")
    if len(body) > 1 and body[0] == "0" and body[1].isdigit():
        return False
    return True


def row_digest(df, columns=None):
    """MD5 over the sorted canonical rows of ``df`` (order-insensitive checksum)."""
    columns = list(df.columns) if columns is None else list(columns)
    lines = sorted(canonical_rows(df, columns))
    digest = hashlib.md5()
    digest.update("\x1f".join(columns).encode("utf-8"))
    for line in lines:
        digest.update(b"\n")
        digest.update(line.encode("utf-8"))
    return digest.hexdigest()


def canonical_rows(df, columns=None):
    columns = list(df.columns) if columns is None else list(columns)
    if not columns:
        return ["" for _ in range(len(df))]
    values = df[columns].astype(object).values.tolist()
    return ["\x1f".join(canonical_value(v) for v in row) for row in values]
