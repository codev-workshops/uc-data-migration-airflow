"""Edge-case tests: missing feed file, zero fraud alerts, and empty feed."""

from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
import pytest

from insurance_claims_dag import FEED_COLUMNS, run_pipeline, task_check_feed


def test_missing_feed_file_raises_like_sas_abort(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="CLAIMS_FEED_20240199|CLAIMS_FEED_20240201"):
        task_check_feed(proc_date="2024-02-01", data_dir=tmp_path)


def test_zero_fraud_alerts_skips_email_and_alert_load(
    sample_data_dir: Path,
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "input"
    output_dir = tmp_path / "output"
    data_dir.mkdir()

    shutil.copy(sample_data_dir / "policies.csv", data_dir / "policies.csv")
    shutil.copy(sample_data_dir / "fraud_indicators.csv", data_dir / "fraud_indicators.csv")

    # Feed with only LOW-risk valid claim (CLM001)
    feed = pd.read_csv(sample_data_dir / "claims_feed_20240115.csv")
    low_only = feed[feed["CLAIM_ID"] == "CLM001"]
    low_only.to_csv(data_dir / "claims_feed_20240116.csv", index=False)

    result = run_pipeline(proc_date="2024-01-16", data_dir=data_dir, output_dir=output_dir)

    assert result["nobs_new"] == 1
    assert result["nobs_fraud"] == 0
    assert result["branch"] == "skip_fraud_alert"
    assert result["siu_email_triggered"] is False
    assert result["fraud_alerts_path"] is None
    assert not (output_dir / "fraud_alerts.csv").exists()
    assert len(pd.read_csv(output_dir / "claims_register.csv")) == 1


def test_empty_feed_completes_cleanly(
    sample_data_dir: Path,
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "input"
    output_dir = tmp_path / "output"
    data_dir.mkdir()

    shutil.copy(sample_data_dir / "policies.csv", data_dir / "policies.csv")
    shutil.copy(sample_data_dir / "fraud_indicators.csv", data_dir / "fraud_indicators.csv")
    pd.DataFrame(columns=FEED_COLUMNS).to_csv(
        data_dir / "claims_feed_20240117.csv", index=False
    )

    result = run_pipeline(proc_date="2024-01-17", data_dir=data_dir, output_dir=output_dir)

    assert result["nobs_new"] == 0
    assert result["nobs_invalid"] == 0
    assert result["nobs_auto"] == 0
    assert result["nobs_review"] == 0
    assert result["nobs_fraud"] == 0
    assert result["branch"] == "skip_fraud_alert"
    assert result["siu_email_triggered"] is False
    assert pd.read_csv(output_dir / "claims_register.csv").empty
    assert pd.read_csv(output_dir / "claims_review_queue.csv").empty
    assert pd.read_csv(output_dir / "claims_invalid.csv").empty
