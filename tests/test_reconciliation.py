"""End-to-end reconciliation tests against hand-computed golden CSVs."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from insurance_claims_dag import format_claim_status, run_pipeline


def _assert_matches_golden(actual_path: Path, expected_path: Path) -> None:
    actual_df = pd.read_csv(actual_path)
    expected_df = pd.read_csv(expected_path)

    assert len(actual_df) == len(expected_df), (
        f"Row count mismatch for {actual_path.name}: "
        f"actual={len(actual_df)} vs expected={len(expected_df)}"
    )
    assert list(actual_df.columns) == list(expected_df.columns)

    diff = actual_df.compare(expected_df)
    assert diff.empty, f"Field-level diff for {actual_path.name}:\n{diff}"


def test_end_to_end_reconciliation_against_golden_outputs(
    sample_data_dir: Path,
    expected_dir: Path,
    proc_date: str,
    tmp_path: Path,
) -> None:
    result = run_pipeline(
        proc_date=proc_date,
        data_dir=sample_data_dir,
        output_dir=tmp_path,
    )

    assert result["nobs_new"] == 11
    assert result["nobs_invalid"] == 5
    assert result["nobs_auto"] == 5
    assert result["nobs_review"] == 6
    assert result["nobs_fraud"] == 2
    assert result["branch"] == "load_fraud_alerts"
    assert result["siu_email_triggered"] is True

    _assert_matches_golden(
        tmp_path / "claims_register.csv",
        expected_dir / "claims_register_expected.csv",
    )
    _assert_matches_golden(
        tmp_path / "claims_review_queue.csv",
        expected_dir / "claims_review_queue_expected.csv",
    )
    _assert_matches_golden(
        tmp_path / "fraud_alerts.csv",
        expected_dir / "fraud_alerts_expected.csv",
    )
    _assert_matches_golden(
        tmp_path / "claims_invalid.csv",
        expected_dir / "claims_invalid_expected.csv",
    )


def test_claim_status_format_mapping(
    sample_data_dir: Path,
    proc_date: str,
    tmp_path: Path,
) -> None:
    run_pipeline(proc_date=proc_date, data_dir=sample_data_dir, output_dir=tmp_path)
    register_df = pd.read_csv(tmp_path / "claims_register.csv")

    code_to_status = dict(
        zip(register_df["ADJUDICATION_RESULT"], register_df["CLAIM_STATUS"])
    )
    assert code_to_status == {
        "APPR": "Approved",
        "PEND": "Pending Approval",
        "DENY": "Denied",
    }
    assert format_claim_status("OPEN") == "Open"
    assert format_claim_status("INV") == "Under Investigation"
    assert format_claim_status("UNMAPPED_CODE") == "Unknown"
