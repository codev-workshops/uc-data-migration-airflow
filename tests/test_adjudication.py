"""Unit tests for Step 3 auto-adjudication rules and PEND reason assembly."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd

from insurance_claims_dag import adjudicate_claims


def _make_fraud_row(**overrides) -> pd.DataFrame:
    base = {
        "CLAIM_ID": "CLM_A1",
        "POLICY_ID": "POL001",
        "CLAIMANT_ID": "CLMT001",
        "LOSS_DATE": date(2024, 1, 10),
        "CLAIMED_AMOUNT": 3000.0,
        "POLICY_TYPE": "AUTO",
        "EFFECTIVE_DATE": date(2023, 6, 1),
        "EXPIRATION_DATE": date(2024, 5, 31),
        "SUM_INSURED": 50000.0,
        "DEDUCTIBLE": 500.0,
        "FRAUD_SCORE": 10.0,
        "INDICATOR_FLAGS": np.nan,
        "FRAUD_RISK": "LOW",
    }
    base.update(overrides)
    return pd.DataFrame([base])


def test_high_fraud_risk_auto_denies_to_manual_review() -> None:
    auto, manual = adjudicate_claims(_make_fraud_row(FRAUD_RISK="HIGH", FRAUD_SCORE=85.0))
    assert auto.empty
    assert len(manual) == 1
    row = manual.iloc[0]
    assert row["ADJUDICATION_RESULT"] == "DENY"
    assert row["ADJUDICATION_REASON"] == "High fraud risk - SIU referral"
    assert row["APPROVED_AMOUNT"] == 0.0


def test_low_risk_small_claim_auto_approves_with_deductible() -> None:
    for policy_type in ("AUTO", "HOME", "RENT"):
        auto, manual = adjudicate_claims(
            _make_fraud_row(POLICY_TYPE=policy_type, CLAIMED_AMOUNT=5000.0, DEDUCTIBLE=500.0)
        )
        assert manual.empty
        assert len(auto) == 1
        row = auto.iloc[0]
        assert row["ADJUDICATION_RESULT"] == "APPR"
        assert row["ADJUDICATION_REASON"] == "Auto-approved: low risk, small claim"
        assert row["APPROVED_AMOUNT"] == 4500.0


def test_low_risk_small_claim_approved_amount_floors_at_zero() -> None:
    auto, manual = adjudicate_claims(
        _make_fraud_row(POLICY_TYPE="AUTO", CLAIMED_AMOUNT=400.0, DEDUCTIBLE=1000.0)
    )
    assert manual.empty
    assert auto.iloc[0]["APPROVED_AMOUNT"] == 0.0


def test_within_25_percent_and_under_50k_auto_approves() -> None:
    # LIFE policy with 45,000 <= 25% of 300,000 (75,000) and <= 50,000
    auto, manual = adjudicate_claims(
        _make_fraud_row(
            POLICY_TYPE="LIFE",
            CLAIMED_AMOUNT=45000.0,
            SUM_INSURED=300000.0,
            DEDUCTIBLE=1000.0,
        )
    )
    assert manual.empty
    assert len(auto) == 1
    row = auto.iloc[0]
    assert row["ADJUDICATION_RESULT"] == "APPR"
    assert row["ADJUDICATION_REASON"] == "Auto-approved: within 25% of sum insured"
    assert row["APPROVED_AMOUNT"] == 44000.0


def test_pend_reason_string_assembly() -> None:
    df = pd.concat(
        [
            # Medium fraud risk only
            _make_fraud_row(
                CLAIM_ID="P1",
                FRAUD_RISK="MEDIUM",
                FRAUD_SCORE=55.0,
                CLAIMED_AMOUNT=3000.0,
                SUM_INSURED=50000.0,
            ),
            # Large claim only (>50000, <=25% of 250000)
            _make_fraud_row(
                CLAIM_ID="P2",
                FRAUD_RISK="LOW",
                CLAIMED_AMOUNT=55000.0,
                SUM_INSURED=250000.0,
            ),
            # Exceeds 25% threshold only (35000 > 30000, <=50000)
            _make_fraud_row(
                CLAIM_ID="P3",
                FRAUD_RISK="LOW",
                CLAIMED_AMOUNT=35000.0,
                SUM_INSURED=120000.0,
            ),
            # All three combined
            _make_fraud_row(
                CLAIM_ID="P4",
                FRAUD_RISK="MEDIUM",
                FRAUD_SCORE=79.0,
                CLAIMED_AMOUNT=60000.0,
                SUM_INSURED=120000.0,
            ),
        ],
        ignore_index=True,
    )

    auto, manual = adjudicate_claims(df)
    assert auto.empty
    assert len(manual) == 4
    reasons = dict(zip(manual["CLAIM_ID"], manual["ADJUDICATION_REASON"]))
    assert reasons["P1"] == "Medium fraud risk"
    assert reasons["P2"] == "Large claim"
    assert reasons["P3"] == "Exceeds 25% threshold"
    assert reasons["P4"] == "Medium fraud risk; Large claim; Exceeds 25% threshold"
    assert manual["APPROVED_AMOUNT"].isna().all()
    assert (manual["ADJUDICATION_RESULT"] == "PEND").all()
