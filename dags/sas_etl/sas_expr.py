"""Translate simple SAS WHERE / subsetting-IF expressions to pandas ``query`` syntax.

Handles the operators that appear in macro calls such as ``%str(Gender="F")``:
``= eq ^= ~= ne > gt >= ge < lt <= le and or not in (...)``. Anything else is
passed through, so pandas expressions (``col.isnull()``) also work.
"""

import re

_STRING = re.compile(r'"(?:[^"]|"")*"|\'(?:[^\']|\'\')*\'')
_WORD_OPS = {
    "eq": "==", "ne": "!=", "gt": ">", "ge": ">=", "lt": "<", "le": "<=",
    "and": "and", "or": "or", "not": "not", "in": "in",
}
_WORD_RE = re.compile(r"\b(eq|ne|gt|ge|lt|le|and|or|not|in)\b", re.IGNORECASE)
_IN_LIST = re.compile(r"\bin\s*\(([^()]*)\)")


def _unquote_sas_string(literal):
    quote = literal[0]
    body = literal[1:-1].replace(quote * 2, quote)
    return repr(body)


def sas_to_pandas(expr):
    """Return a pandas ``DataFrame.query`` expression for a SAS expression."""
    if expr is None:
        return None
    strings = []

    def stash(match):
        strings.append(_unquote_sas_string(match.group(0)))
        return " __SASSTR{}__ ".format(len(strings) - 1)

    text = _STRING.sub(stash, expr)
    text = re.sub(r"\^=|~=", "!=", text)
    text = re.sub(r"(?<![<>!=])=(?!=)", "==", text)
    text = _WORD_RE.sub(lambda m: " {} ".format(_WORD_OPS[m.group(1).lower()]), text)
    text = _IN_LIST.sub(lambda m: "in [{}]".format(",".join(
        part.strip() for part in re.split(r"[,\s]+", m.group(1).strip()) if part.strip()
    )), text)
    for index, literal in enumerate(strings):
        text = text.replace("__SASSTR{}__".format(index), literal)
    return re.sub(r"\s+", " ", text).strip()


def apply_filter(df, expr):
    """Rows of ``df`` where the SAS/pandas expression is true (missing -> false)."""
    if expr is None or not str(expr).strip():
        return df
    mask = df.eval(sas_to_pandas(str(expr)), engine="python")
    if hasattr(mask, "fillna"):
        mask = mask.fillna(False).astype(bool)
    return df[mask]
