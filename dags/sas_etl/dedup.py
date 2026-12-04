"""Python equivalent of %dedup_string (Macro/dedup_string.sas).

%dedup_string is *not* a row-level dedup (PROC SORT NODUPKEY). It is called
inside a data step and removes duplicate tokens from one character variable::

    __temp=&invar;
    call missing(&outvar);
    do __i = 1 by 1;
      __word=scan(__temp,__i,' ');
      if missing(__word) then leave;
      if indexw(upcase(&outvar),upcase(__word)) eq 0 then &outvar=catx(' ',&outvar,__word);
    end;

Semantics reproduced here:

* keep-first: the first occurrence of each token is kept, in input order;
* matching is case-insensitive (``upcase``) but the kept token keeps the
  case of its first occurrence;
* runs of delimiters count as one and leading/trailing delimiters are
  ignored (``scan``); output tokens are joined by a single blank (``catx``);
* a missing input yields a missing output;
* every row is kept; only the string value changes.

The sibling macro %dedup_mstring (Macro/dedup_mstring.sas) does the same for
macro variable strings, honoring INDLM=/DLM=; ``dedup_tokens`` covers both.
"""

from sas_etl.io import is_missing
from sas_etl.params import ParameterError



def split_tokens(value, dlm=" "):
    """Tokens of ``value`` the way ``scan(value, i, dlm)`` returns them."""
    delimiters = set(dlm or " ")
    tokens, current = [], []
    for char in str(value):
        if char in delimiters:
            if current:
                tokens.append("".join(current))
                current = []
        else:
            current.append(char)
    if current:
        tokens.append("".join(current))
    return tokens


def dedup_tokens(value, dlm=" ", out_dlm=" ", legacy_space_only=False):
    """Remove duplicate tokens from one string, keeping the first occurrence.

    ``legacy_space_only=True`` reproduces the shipped macro exactly: its scan()
    hard-codes a blank, so DLM= is ignored (see ETL_MIGRATION_NOTES.md).
    """
    if is_missing(value):
        return None
    tokens = split_tokens(value, " " if legacy_space_only else dlm)
    seen, kept = set(), []
    for token in tokens:
        key = token.upper()
        if key not in seen:
            seen.add(key)
            kept.append(token)
    return out_dlm.join(kept) if kept else None


def dedup_string(df, invar, outvar=None, dlm=None, out_dlm=" ", legacy_space_only=False):
    """Apply %dedup_string(invar=, outvar=, dlm=) to every row of ``df``."""
    if not invar:
        raise ParameterError("INVAR is required")
    columns = {str(c).upper(): c for c in df.columns}
    if invar.upper() not in columns:
        raise ParameterError("INVAR={} is not a column of the input".format(invar))
    source = columns[invar.upper()]
    target = columns.get((outvar or invar).upper(), outvar or source)
    dlm = dlm if dlm else " "
    out = df.copy()
    out[target] = [
        dedup_tokens(v, dlm=dlm, out_dlm=out_dlm, legacy_space_only=legacy_space_only)
        for v in df[source].tolist()
    ]
    return out, source, target
