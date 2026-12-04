"""Python equivalent of %export_csv (Macro/export_csv.sas -> Macro/export_dlm.sas).

%export_csv validates its parameters with %parmv and calls
``%export_dlm(dbms=csv, ...)``, which writes the file with::

    data _null_;
       file &path dsd dlm="," lrecl=&lrecl;
       set &data;
       if _n_ eq 1 then link header;   (names, or labels when LABEL=Y)
       put (_all_)(:);
    run;
"""

import csv
import io as _io
import math
import os

from sas_etl.io import is_missing
from sas_etl.params import ParameterError, as_bool, positive_int


class OutputExistsError(Exception):
    """File exists and REPLACE=N: SAS logs a WARNING, sets syscc=4 and writes nothing."""


def resolve_output_path(path, member_name, extension=".csv"):
    """Mirror export_dlm path handling: a directory gets ``<member>.csv`` appended."""
    if not path:
        raise ParameterError("PATH is required")
    if os.path.isdir(path):
        return os.path.join(path, member_name + extension)
    directory = os.path.dirname(os.path.abspath(path))
    if not os.path.isdir(directory):
        raise ParameterError(
            "The directory {} does not exist.  No output created".format(directory)
        )
    return path


def sas_best(value, width=12):
    """Approximate the SAS BESTw. format used by list PUT for unformatted numerics."""
    if value == 0:
        return "0"
    if float(value).is_integer() and abs(value) < 10 ** width:
        text = str(int(value))
        if len(text) <= width:
            return text
    for decimals in range(width, -1, -1):
        text = "{:.{}f}".format(value, decimals)
        if "." in text:
            text = text.rstrip("0").rstrip(".")
        if text.startswith("0.") and len(text) > width:
            continue
        if text.startswith("-0.") and len(text) > width:
            continue
        if len(text) <= width and text not in ("0", "-0"):
            return text
    for precision in range(width, 0, -1):
        mantissa, _, exponent = "{:.{}e}".format(value, precision - 1).partition("e")
        if "." in mantissa:
            mantissa = mantissa.rstrip("0").rstrip(".")
        text = "{}E{}".format(mantissa, int(exponent))
        if len(text) <= width:
            return text
    return "{:.{}E}".format(value, 0)


def format_value(value, numeric, missing_numeric=".", numeric_format="best12"):
    """Text written by ``put var :`` for one value."""
    if numeric:
        if is_missing(value):
            return missing_numeric
        number = float(value)
        if math.isnan(number):
            return missing_numeric
        if numeric_format == "raw":
            return repr(number) if not number.is_integer() else str(int(number))
        return sas_best(number, int(numeric_format.lower().replace("best", "") or 12))
    if is_missing(value):
        return ""
    return str(value).rstrip()


def numeric_columns(df):
    return {col: df[col].dtype.kind in "iufb" for col in df.columns}


def render_rows(df, missing_numeric=".", numeric_format="best12"):
    """All data rows as lists of output field strings."""
    kinds = numeric_columns(df)
    columns = list(df.columns)
    return [
        [format_value(v, kinds[c], missing_numeric, numeric_format) for c, v in zip(columns, row)]
        for row in df.astype(object).values.tolist()
    ]


def header_fields(columns, label=False, labels=None):
    labels = labels or {}
    return [str(labels.get(c, c)) if label else str(c) for c in columns]


def export_csv(
    df,
    path,
    member_name,
    replace=False,
    label=False,
    header=True,
    lrecl=32767,
    delimiter=",",
    labels=None,
    missing_numeric=".",
    numeric_format="best12",
    line_terminator="\n",
):
    """Write ``df`` the way %export_csv does and return a summary dict."""
    replace = as_bool("REPLACE", replace)
    label = as_bool("LABEL", label)
    header = as_bool("HEADER", header)
    lrecl = positive_int("LRECL", lrecl) or 32767
    if not delimiter or len(delimiter) != 1:
        raise ParameterError("DELIMITER must be a single character, got {!r}".format(delimiter))

    out_path = resolve_output_path(path, member_name)
    if os.path.exists(out_path) and not replace:
        raise OutputExistsError(
            'WARNING: "{}" already exists. Specify REPLACE to overwrite. '
            "No output created.".format(out_path)
        )

    lines = []
    # SAS writes the header via "if _n_ eq 1 then link header" after SET: an empty
    # input never reaches it, so an empty dataset produces an empty file.
    if header and len(df):
        lines.append(header_fields(df.columns, label, labels))
    lines.extend(render_rows(df, missing_numeric, numeric_format))

    buffer = _io.StringIO()
    # DSD: quote fields containing the delimiter or quotes, double embedded quotes.
    writer = csv.writer(
        buffer, delimiter=delimiter, quotechar='"', quoting=csv.QUOTE_MINIMAL,
        lineterminator=line_terminator,
    )
    for number, fields in enumerate(lines, start=1):
        start = buffer.tell()
        writer.writerow(fields)
        length = buffer.tell() - start - len(line_terminator)
        if length > lrecl:
            raise ParameterError(
                "Record {} is {} characters, longer than LRECL={}".format(number, length, lrecl)
            )
    with open(out_path, "w", newline="", encoding="utf-8") as handle:
        handle.write(buffer.getvalue())

    return {
        "path": out_path,
        "rows": int(len(df)),
        "columns": [str(c) for c in df.columns],
        "header": header_fields(df.columns, label, labels) if header else None,
    }
