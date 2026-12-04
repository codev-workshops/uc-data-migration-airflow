"""Parameter validation helpers: the Python replacement for %parmv."""

_TRUE = {"1", "ON", "Y", "YES", "T", "TRUE"}
_FALSE = {"0", "OFF", "N", "NO", "F", "FALSE"}


class ParameterError(ValueError):
    """Raised for an invalid macro parameter (SAS: parmerr=1)."""


def as_bool(name, value):
    """Map a %parmv boolean (0 1 OFF N NO F FALSE ON Y YES T TRUE) to bool."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    text = str(value).strip().upper()
    if text in _TRUE:
        return True
    if text in _FALSE:
        return False
    raise ParameterError(
        "{}={!r} is invalid; valid values are 0 1 OFF N NO F FALSE ON Y YES T TRUE".format(
            name, value
        )
    )


def positive_int(name, value, required=False):
    """%parmv(_val=POSITIVE): a positive integer, or None when optional and blank."""
    if value is None or (isinstance(value, str) and not value.strip()):
        if required:
            raise ParameterError("{} is required".format(name))
        return None
    try:
        number = int(str(value).strip())
    except ValueError:
        raise ParameterError("{}={!r} must be a positive integer".format(name, value))
    if number <= 0:
        raise ParameterError("{}={!r} must be a positive integer".format(name, value))
    return number


def require(cfg, name):
    """%parmv(_req=1): the parameter must be present and non-blank."""
    value = cfg.get(name)
    if value is None or (isinstance(value, str) and not value.strip()):
        raise ParameterError("{} is required".format(name))
    return value


def one_of(name, value, allowed):
    """%parmv(_val=A B C,_case=U): upper-cased value must be in the allowed list."""
    text = str(value).strip().upper()
    if text not in allowed:
        raise ParameterError(
            "{}={!r} is invalid; valid values are {}".format(name, value, " ".join(allowed))
        )
    return text


def merge_config(*layers):
    """Merge config dicts left to right; later layers override earlier ones."""
    merged = {}
    for layer in layers:
        if layer:
            merged.update(layer)
    return merged
