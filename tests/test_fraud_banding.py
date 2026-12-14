"""Unit tests for Step 2 fraud risk banding and NaN/missing handling."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

from insurance_claims_dag import band_fraud_risk, screen_fraud


@pytest.mark.parametrize(
    ("score", "expected_band"),
    [
        (0, "LOW"),
        (49, "LOW"),
        (49.99, "LOW"),
        (50, "MEDIUM"),
        (79, "MEDIUM"),
        (79.99, "MEDIUM"),
        (80, "HIGH"),
        (95, "HIGH"),
        (None, "LOW"),
        (np.nan, "LOW"),
        (pd.NA, "LOW"),
    ],
)
def test_fraud_score_banding_boundaries_and_missing(score, expected_band: str) -> None:
    assert band_fraud_risk(score) == expected_band


def test_screen_fraud_left_join_null_and_alert_reason() -> None:
    valid_df = pd.DataFrame(
        [
            {
                "CLAIM_ID": "C1",
                "POLICY_ID": "POL001",
                "CLAIMANT_ID": "CLMT_NO_MATCH",
                "LOSS_DATE": date(2024, 1, 10),
                "CLAIMED_AMOUNT": 1000.0,
                "POLICY_TYPE": "AUTO",
                "EFFECTIVE_DATE": date(2023, 6, 1),
                "EXPIRATION_DATE": date(2024, 5, 31),
                "SUM_INSURED": 50000.0,
                "DEDUCTIBLE": 500.0,
            },
            {
                "CLAIM_ID": "C2",
                "POLICY_ID": "POL007",
                "CLAIMANT_ID": "CLMT_HIGH",
                "LOSS_DATE": date(2024, 1, 10),
                "CLAIMED_AMOUNT": 4000.0,
                "POLICY_TYPE": "RENT",
                "EFFECTIVE_DATE": date(2023, 5, 1),
                "EXPIRATION_DATE": date(2024, 4, 30),
                "SUM_INSURED": 20000.0,
                "DEDUCTIBLE": 500.0,
            },
            {
                "CLAIM_ID": "C3",
                "POLICY_ID": "POL008",
                "CLAIMANT_ID": "CLMT_HIGH_NO_FLAGS",
                "LOSS_DATE": date(2024, 1, 10),
                "CLAIMED_AMOUNT": 5000.0,
                "POLICY_TYPE": "LIFE",
                "EFFECTIVE_DATE": date(2023, 1, 1),
                "EXPIRATION_DATE": date(2025, 12, 31),
                "SUM_INSURED": 100000.0,
                "DEDUCTIBLE": 0.0,
            },
        ]
    )
    indicators_df = pd.DataFrame(
        [
            {
                "POLICY_ID": "POL007",
                "CLAIMANT_ID": "CLMT_HIGH",
                "FRAUD_SCORE": 80,
                "INDICATOR_FLAGS": "STAGED_LOSS_PATTERN",
            },
            {
                "POLICY_ID": "POL008",
                "CLAIMANT_ID": "CLMT_HIGH_NO_FLAGS",
                "FRAUD_SCORE": 88,
                "INDICATOR_FLAGS": np.nan,
            },
        ]
    )

    fraud_check, fraud_alerts = screen_fraud(valid_df, indicators_df, proc_date="2024-01-15")

    assert len(fraud_check) == 3
    row_unmatched = fraud_check.loc[fraud_check["CLAIM_ID"] == "C1"].iloc[0]
    assert pd.isna(row_unmatched["FRAUD_SCORE"])
    assert row_unmatched["FRAUD_RISK"] == "LOW"

    assert len(fraud_alerts) == 2
    alert_with_flags = fraud_alerts.loc[fraud_alerts["CLAIM_ID"] == "C2"].iloc[0]
    assert alert_with_flags["ALERT_REASON"] == "Fraud score: 80; STAGED_LOSS_PATTERN"
    assert alert_with_flags["ALERT_DATE"] == date(2024, 1, 15)

    alert_without_flags = fraud_alerts.loc[fraud_alerts["CLAIM_ID"] == "C3"].iloc[0]
    assert alert_without_flags["ALERT_REASON"] == "Fraud score: 88"
