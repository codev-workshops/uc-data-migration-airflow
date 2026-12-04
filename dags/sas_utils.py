"""Python equivalents of the SAS utility macros used by the control-table pattern.

Translated from ts-sas-legacy-analytics/Macro:

* ``loop.sas``          -> :func:`loop`
* ``loop_control.sas``  -> :func:`loop_control`
* ``execute_macro.sas`` -> :func:`execute_macro`

Standard library only, so the module can be imported from DAG files and from
plain Python without extra packages.
"""

import csv
import importlib
import inspect
import logging
import os
import re
from collections.abc import Mapping

log = logging.getLogger(__name__)

ITER_KEY = "__iter__"


def loop(items, func, dlm=" "):
    """Call ``func(word, __iter__)`` for each token in ``items`` (``%loop``).

    ``items`` is a delimited string or an iterable of tokens. As with
    ``%qscan``, every character in ``dlm`` is a delimiter, consecutive
    delimiters count as one, and empty tokens are skipped. ``__iter__`` is the
    1-based token number. Returns the list of ``func`` results.
    """
    if not callable(func):
        raise TypeError("loop: func must be callable")
    if items is None:
        return []
    if isinstance(items, str):
        if not dlm:
            raise ValueError("loop: dlm must not be empty")
        tokens = re.split("[" + re.escape(dlm) + "]+", items)
    else:
        tokens = items
    results = []
    iteration = 0
    for word in tokens:
        if word is None or (isinstance(word, str) and word.strip() == ""):
            continue
        iteration += 1
        results.append(func(word.strip() if isinstance(word, str) else word, iteration))
    return results


def _read_control(control, connection=None):
    """Return the control source as a list of dicts, raising if it does not exist."""
    if control is None:
        raise ValueError("loop_control: the control table is required")

    if isinstance(control, (str, os.PathLike)):
        path = os.fspath(control)
        if not os.path.isfile(path):
            raise FileNotFoundError("The %s dataset or view does not exist" % path)
        with open(path, newline="") as handle:
            return [dict(row) for row in csv.DictReader(handle)]

    if hasattr(control, "to_dict") and hasattr(control, "columns"):
        return list(control.to_dict(orient="records"))

    if hasattr(control, "select") and hasattr(control, "name") and hasattr(control, "c"):
        if connection is None:
            raise ValueError("loop_control: a SQLAlchemy connection is required for a Table")
        if not connection.dialect.has_table(connection, control.name, schema=control.schema):
            raise LookupError("The %s dataset or view does not exist" % control.name)
        return [_row_to_dict(row) for row in connection.execute(control.select())]

    if isinstance(control, Mapping):
        raise TypeError("loop_control: pass a list of dicts, not a single dict")

    try:
        return [_row_to_dict(row) for row in control]
    except TypeError:
        raise TypeError("loop_control: unsupported control source %r" % type(control).__name__)


def _row_to_dict(row):
    if isinstance(row, Mapping):
        return dict(row)
    if hasattr(row, "_mapping"):
        return dict(row._mapping)
    if hasattr(row, "_asdict"):
        return dict(row._asdict())
    if hasattr(row, "keys"):
        return {key: row[key] for key in row.keys()}
    raise TypeError("loop_control: control rows must be mappings, got %r" % type(row).__name__)


def _call_with_accepted(func, kwargs):
    """Call ``func`` with the keyword arguments its signature accepts."""
    try:
        params = inspect.signature(func).parameters.values()
    except (TypeError, ValueError):
        return func(**kwargs)
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params):
        return func(**kwargs)
    accepted = {
        p.name
        for p in params
        if p.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }
    return func(**{k: v for k, v in kwargs.items() if k in accepted})


def loop_control(control, func, connection=None):
    """Call ``func(**row, __iter__=n)`` for each record of a control table (``%loop_control``).

    ``control`` can be:

    * a list (or other iterable) of dicts or row objects,
    * a path to a CSV file with a header row,
    * a DataFrame-like object exposing ``to_dict(orient="records")``,
    * a SQLAlchemy ``Table`` (pass ``connection``).

    Like the SAS ``exist()`` check, a missing CSV file or table raises an error
    before any row is processed. Columns become keyword arguments, as
    ``%syscall set`` turns each dataset variable into a macro variable; columns
    the function does not accept are dropped unless it takes ``**kwargs``.
    Returns the list of ``func`` results.
    """
    if not callable(func):
        raise TypeError("loop_control: func must be callable")
    rows = _read_control(control, connection=connection)
    results = []
    for iteration, row in enumerate(rows, start=1):
        kwargs = dict(row)
        kwargs[ITER_KEY] = iteration
        results.append(_call_with_accepted(func, kwargs))
    return results


def _lookup(namespace, name):
    if namespace is None:
        return None
    if isinstance(namespace, Mapping):
        if name in namespace:
            return namespace[name]
        lowered = name.lower()
        for key, value in namespace.items():
            if isinstance(key, str) and key.lower() == lowered:
                return value
        return None
    return getattr(namespace, name, None)


def execute_macro(name, registry, *args, sasautos=None, **kwargs):
    """Call ``name`` if it can be found, otherwise do nothing (``%execute_macro``).

    The search order mirrors the SAS macro:

    1. ``registry`` (a dict of callables), like the compiled macros in
       ``work.sasmacr``. Names are matched exactly, then case-insensitively,
       because SAS macro names are not case sensitive.
    2. ``sasautos``: a module, a module name, or a list of them, searched in
       order like the ``SASAUTOS`` autocall path.

    A ``name`` such as ``"report(region=EU)"`` is looked up as ``report``; any
    arguments for the call are passed in ``args`` and ``kwargs``. Returns the
    function's result, or ``None`` when the name is empty or not found.
    """
    if name is None or str(name).strip() == "":
        return None
    macroname = str(name).split("(", 1)[0].strip()

    func = _lookup(registry, macroname)
    source = "registry"

    if not callable(func):
        func = None
        if sasautos is not None:
            search_path = sasautos if isinstance(sasautos, (list, tuple)) else [sasautos]
            for entry in search_path:
                module = importlib.import_module(entry) if isinstance(entry, str) else entry
                candidate = getattr(module, macroname, None)
                if callable(candidate):
                    func = candidate
                    source = getattr(module, "__name__", repr(module))
                    break

    if func is None:
        log.debug("execute_macro: %s not found; nothing to run", macroname)
        return None

    log.info("execute_macro: running %s from %s", macroname, source)
    return func(*args, **kwargs)
