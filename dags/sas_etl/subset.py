"""Python equivalent of %subset_data (Macro/subset_data.sas).

The macro generates::

    data &out;
       set &data (firstobs=&firstobs obs=&lastobs rename=(&rename));
       if (a le _N_ le b) or ...;   (from OBS=)
       where &where;
       if &if;
       keep &keep;
       drop &drop;
    run;

SAS evaluation order, which this module reproduces:

1. RENAME= is applied as rows are read, so WHERE/IF/KEEP/DROP use new names.
2. WHERE filters rows at read time; FIRSTOBS=/OBS= then count only rows
   that satisfy the WHERE.
3. ``_N_`` counts data step iterations, i.e. the 1-based position among the
   rows that survived steps 1-2; OBS= ranges and IF are tested against it.
4. KEEP/DROP select output variables without reordering them.
"""

import logging
import re

from sas_etl.io import is_missing
from sas_etl.params import ParameterError, positive_int
from sas_etl.sas_expr import apply_filter

log = logging.getLogger(__name__)


def parse_obs(obs):
    """``"1-5 or 11-15 or 20"`` -> [(1, 5), (11, 15), (20, 20)]."""
    if obs is None or not str(obs).strip():
        return []
    ranges = []
    for part in re.split(r"\s*\bor\b\s*", str(obs).strip(), flags=re.IGNORECASE):
        part = re.sub(r"\s*-\s*", "-", part.strip())
        match = re.fullmatch(r"(\d+)(?:-(\d+))?", part)
        if not match:
            raise ParameterError("OBS={!r}: cannot parse {!r}".format(obs, part))
        low = int(match.group(1))
        high = int(match.group(2) or low)
        ranges.append((low, high))
    return ranges


def parse_rename(rename):
    """``"Sex=Gender F2=Institution"`` (or a dict) -> {"Sex": "Gender", ...}."""
    if not rename:
        return {}
    if isinstance(rename, dict):
        return dict(rename)
    pairs = re.findall(r"(\w+)\s*=\s*(\w+)", str(rename))
    if not pairs:
        raise ParameterError("RENAME={!r} is not a valid rename list".format(rename))
    return dict(pairs)


def _lookup(columns, name):
    for col in columns:
        if str(col).upper() == name.upper():
            return col
    return None


def expand_varlist(spec, df):
    """Expand a SAS variable list against ``df``'s columns (case-insensitive).

    Supports names, ``_all_``, ``_numeric_``, ``_character_``, ``x1-x3``
    numbered ranges, ``a--c`` / ``a-numeric-c`` / ``a-character-c`` positional
    ranges and ``abc:`` prefix lists. Unknown names are logged and ignored, as
    SAS only warns for them in KEEP/DROP statements.
    """
    if spec is None:
        return []
    if isinstance(spec, (list, tuple)):
        spec = " ".join(str(s) for s in spec)
    text = re.sub(r"\s*-\s*", "-", str(spec).strip())
    columns = list(df.columns)
    numeric = {c: df[c].dtype.kind in "iufb" for c in columns}
    selected = []

    def add(cols):
        for col in cols:
            if col not in selected:
                selected.append(col)

    for token in text.split():
        lower = token.lower()
        if lower == "_all_":
            add(columns)
        elif lower == "_numeric_":
            add(c for c in columns if numeric[c])
        elif lower == "_character_":
            add(c for c in columns if not numeric[c])
        elif token.endswith(":"):
            add(c for c in columns if str(c).upper().startswith(token[:-1].upper()))
        elif re.fullmatch(r"\w+-(?:-|numeric-|character-)\w+", token, flags=re.IGNORECASE):
            first, kind, last = re.fullmatch(
                r"(\w+)-(-|numeric-|character-)(\w+)", token, flags=re.IGNORECASE
            ).groups()
            start, end = _lookup(columns, first), _lookup(columns, last)
            if start is None or end is None:
                raise ParameterError("variable range {!r} not found".format(token))
            i, j = columns.index(start), columns.index(end)
            span = columns[min(i, j): max(i, j) + 1]
            kind = kind.lower()
            if kind == "numeric-":
                span = [c for c in span if numeric[c]]
            elif kind == "character-":
                span = [c for c in span if not numeric[c]]
            add(span)
        elif re.fullmatch(r"[A-Za-z_]\w*?\d+-[A-Za-z_]\w*?\d+", token):
            first, last = token.split("-")
            p1, n1 = re.fullmatch(r"(.*?)(\d+)", first).groups()
            p2, n2 = re.fullmatch(r"(.*?)(\d+)", last).groups()
            if p1.upper() != p2.upper():
                raise ParameterError("numbered range {!r} needs a common prefix".format(token))
            for number in range(int(n1), int(n2) + 1):
                col = _lookup(columns, "{}{}".format(p1, number))
                if col is None:
                    raise ParameterError("variable {}{} not found".format(p1, number))
                add([col])
        else:
            col = _lookup(columns, token)
            if col is None:
                log.warning("WARNING: The variable %s in the DROP, KEEP, or RENAME list "
                            "has never been referenced.", token)
            else:
                add([col])
    return selected


def subset_data(
    df,
    where=None,
    if_=None,
    firstobs=None,
    lastobs=None,
    obs=None,
    keep=None,
    drop=None,
    rename=None,
    drop_all_missing_rows=False,
):
    """Return the subset of ``df`` that %subset_data would write to OUT=."""
    firstobs = positive_int("FIRSTOBS", firstobs)
    lastobs = positive_int("LASTOBS", lastobs)
    ranges = parse_obs(obs)
    renames = parse_rename(rename)

    out = df.copy()
    if renames:
        mapping = {}
        for old, new in renames.items():
            col = _lookup(out.columns, old)
            if col is None:
                raise ParameterError("RENAME: variable {} not found".format(old))
            mapping[col] = new
        out = out.rename(columns=mapping)

    out = apply_filter(out, where)

    start = (firstobs or 1) - 1
    stop = lastobs if lastobs is not None else len(out)
    out = out.iloc[start:stop] if stop > start else out.iloc[0:0]

    if ranges:
        position = range(1, len(out) + 1)
        mask = [any(low <= n <= high for low, high in ranges) for n in position]
        out = out[mask]

    out = apply_filter(out, if_)

    if drop_all_missing_rows:
        # %subset_data(if=%str(not missing(cats(of _all_)))) with options missing=" "
        blank = [all(is_missing(v) for v in row) for row in out.astype(object).values.tolist()]
        out = out[[not b for b in blank]]

    if keep:
        kept = set(expand_varlist(keep, out))
        out = out[[c for c in out.columns if c in kept]]
    if drop:
        dropped = set(expand_varlist(drop, out))
        out = out[[c for c in out.columns if c not in dropped]]

    return out.reset_index(drop=True)
