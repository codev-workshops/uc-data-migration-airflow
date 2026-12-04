"""Row-count and checksum checks used by every DAG's validation task."""

import logging
from collections import Counter

from sas_etl.io import canonical_rows, row_digest

log = logging.getLogger(__name__)


class ValidationError(Exception):
    """A validation check failed; raising it fails the Airflow task."""


class Checks(object):
    """Collect named checks, log each one, and fail once at the end with all failures."""

    def __init__(self, name):
        self.name = name
        self.results = []

    def check(self, label, ok, detail=""):
        self.results.append({"check": label, "ok": bool(ok), "detail": str(detail)})
        (log.info if ok else log.error)("[%s] %s: %s %s", self.name, label, "PASS" if ok else "FAIL", detail)
        return ok

    def equal(self, label, actual, expected):
        return self.check(label, actual == expected, "actual={!r} expected={!r}".format(actual, expected))

    def finish(self):
        failed = [r for r in self.results if not r["ok"]]
        if failed:
            raise ValidationError("{}: {} of {} checks failed: {}".format(
                self.name, len(failed), len(self.results), "; ".join(
                    "{} ({})".format(r["check"], r["detail"]) for r in failed)))
        log.info("[%s] all %d checks passed", self.name, len(self.results))
        return {"checks": self.results, "passed": True}


def missing_rows(subset_df, superset_df, columns):
    """Rows of ``subset_df`` (projected on ``columns``) not available in ``superset_df``."""
    available = Counter(canonical_rows(superset_df, columns))
    missing = 0
    for row in canonical_rows(subset_df, columns):
        if available[row] > 0:
            available[row] -= 1
        else:
            missing += 1
    return missing


def add_expected_checks(checks, cfg, rows, digest):
    """Optional golden values (e.g. from a SAS-side export) in the config."""
    if cfg.get("expected_row_count") is not None:
        checks.equal("row count matches expected_row_count", rows, int(cfg["expected_row_count"]))
    if cfg.get("expected_checksum"):
        checks.equal("row checksum matches expected_checksum", digest, cfg["expected_checksum"])


__all__ = ["Checks", "ValidationError", "missing_rows", "add_expected_checks", "row_digest"]
