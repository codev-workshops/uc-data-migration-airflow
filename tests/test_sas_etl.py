import csv
import os

import numpy as np
import pandas as pd
import pytest

from sas_etl.compare import compare_datasets, run_compare
from sas_etl.dedup import dedup_string, dedup_tokens
from sas_etl.export_csv import OutputExistsError, export_csv, sas_best
from sas_etl.io import row_digest
from sas_etl.params import ParameterError, as_bool
from sas_etl.sas_expr import sas_to_pandas
from sas_etl.subset import parse_obs, subset_data

SAMPLE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dags", "sample_data")


def test_as_bool_matches_parmv():
    assert as_bool("X", "y") and as_bool("X", "1") and not as_bool("X", "off")
    with pytest.raises(ParameterError):
        as_bool("X", "maybe")


def test_export_csv_header_quoting_and_missing(tmp_path):
    df = pd.DataFrame({"NAME": ["a,b", 'say "hi"', None], "AMT": [1.5, np.nan, 3.0]})
    result = export_csv(df, str(tmp_path), "TEST", header="Y")
    assert result["path"].endswith("TEST.csv")
    with open(result["path"], newline="") as handle:
        rows = list(csv.reader(handle))
    assert rows[0] == ["NAME", "AMT"]
    assert rows[1:] == [["a,b", "1.5"], ['say "hi"', "."], ["", "3"]]
    with pytest.raises(OutputExistsError):
        export_csv(df, str(tmp_path), "TEST")


def test_export_csv_labels(tmp_path):
    df = pd.DataFrame({"A": [1]})
    path = export_csv(df, str(tmp_path / "x.csv"), "X", label="Y", labels={"A": "Alpha"})["path"]
    assert open(path).read().splitlines()[0] == "Alpha"


def test_sas_best12():
    assert sas_best(1.0) == "1"
    assert sas_best(0.1 + 0.2) == "0.3"


def test_sas_expression_translation():
    assert "==" in sas_to_pandas("A = 1")
    assert "!=" in sas_to_pandas("A ne 'x'")


def test_subset_rename_where_obs_keep():
    df = pd.DataFrame({"ID": range(1, 21), "V": list("ab" * 10)})
    out = subset_data(df, rename="V=VAL", where='VAL = "a"', obs="1-3 or 5", keep="ID VAL")
    assert list(out.columns) == ["ID", "VAL"]
    assert out["ID"].tolist() == [1, 3, 5, 9]
    assert parse_obs("1-5 or 11-15") == [(1, 5), (11, 15)]


def test_dedup_keep_first_case_insensitive():
    assert dedup_tokens("b A a c B") == "b A c"
    assert dedup_tokens("x,y,X", dlm=",", out_dlm=",") == "x,y"
    assert dedup_tokens("x,y,X", dlm=",", legacy_space_only=True) == "x,y,X"
    out, source, target = dedup_string(pd.DataFrame({"S": ["a a", None]}), "S", "T")
    assert out["T"].tolist()[0] == "a" and out["T"].isna().tolist()[1]
    assert len(out) == 2


def test_compare_by_reports_differences():
    base = pd.DataFrame({"ID": [1, 2, 3], "X": [1.0, 2.0, 3.0], "S": ["a", "b", "c"]})
    comp = pd.DataFrame({"id": [1, 2, 4], "X": [1.0, 2.5, 4.0], "S": ["a ", "b", "d"], "NEW": [0, 0, 0]})
    rep = compare_datasets(base, comp, "B", "C", by="ID")
    assert (rep["obs_in_both"], rep["obs_base_only"], rep["obs_comp_only"]) == (2, 1, 1)
    assert rep["comp_only_variables"] == ["NEW"]
    assert rep["values_unequal"] == 1 and not rep["identical"]


def test_compare_positional_and_fuzz():
    base = pd.DataFrame({"X": [1.0, 2.0]})
    comp = pd.DataFrame({"X": [1.0, 2.0000000001]})
    assert not compare_datasets(base, comp, "B", "C")["identical"]
    assert compare_datasets(base, comp, "B", "C", method="ABSOLUTE", criterion=1e-6)["identical"]


def test_compare_library_sample():
    report, text = run_compare(os.path.join(SAMPLE, "compare", "base"), os.path.join(SAMPLE, "compare", "comp"),
                               by=os.path.join(SAMPLE, "compare", "keys.csv"))
    assert report["type"] == "LIB"
    assert len(report["datasets"]) == 2
    accounts = [d for d in report["datasets"] if "CUST_ACCOUNTS" in d["base"]][0]
    assert (accounts["obs_base_only"], accounts["obs_comp_only"]) == (1, 1)
    assert any("BRANCH_ONLY_IN_BASE" in line for line in text)


def test_row_digest_order_insensitive():
    a = pd.DataFrame({"A": [1, 2], "B": ["x", None]})
    assert row_digest(a) == row_digest(a.iloc[::-1])
    assert row_digest(pd.DataFrame({"A": [1.0]})) == row_digest(pd.DataFrame({"A": [1]}))


def test_row_digest_ignores_float_parse_noise():
    assert row_digest(pd.DataFrame({"R": [0.24100000000000002]})) == row_digest(pd.DataFrame({"R": ["0.241"]}))


def test_export_csv_empty_dataset_has_no_header(tmp_path):
    path = export_csv(pd.DataFrame({"A": []}), str(tmp_path), "EMPTY")["path"]
    assert open(path).read() == ""
