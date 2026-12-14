"""Unit tests for Step 1 validation rules and SAS catx VALIDATION_ERROR formatting."""

from __future__ import annotations

import pandas as pd

from insurance_claims_dag import validate_claims


def _make_claim(
    claim_id: str = "CLM_T1",
    policy_id: str = "POL001",
    claimant_id: str = "CLMT_T1",
    loss_date: str = "2024-01-10",
    claimed_amount: float = 1000.0,
) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "CLAIM_ID": claim_id,
                "POLICY_ID": policy_id,
                "CLAIMANT_ID": claimant_id,
                "LOSS_DATE": loss_date,
                "CLAIMED_AMOUNT": claimed_amount,
            }
        ]
    )


def test_unknown_policy_rejected(policies_df: pd.DataFrame) -> None:
    valid, invalid = validate_claims(_make_claim(policy_id="POL_MISSING"), policies_df)
    assert valid.empty
    assert len(invalid) == 1
    assert invalid.iloc[0]["VALIDATION_ERROR"] == "Policy not found or inactive: POL_MISSING"


def test_inactive_policy_rejected(policies_df: pd.DataFrame) -> None:
    valid, invalid = validate_claims(_make_claim(policy_id="POL009"), policies_df)
    assert valid.empty
    assert len(invalid) == 1
    assert invalid.iloc[0]["VALIDATION_ERROR"] == "Policy not found or inactive: POL009"


def test_loss_date_before_effective_date_rejected(policies_df: pd.DataFrame) -> None:
    # POL001 effective 2023-06-01 to 2024-05-31
    valid, invalid = validate_claims(
        _make_claim(policy_id="POL001", loss_date="2023-05-31"),
        policies_df,
    )
    assert valid.empty
    assert len(invalid) == 1
    assert (
        invalid.iloc[0]["VALIDATION_ERROR"]
        == "Loss date 31MAY2023 outside policy period 01JUN2023 - 31MAY2024"
    )


def test_loss_date_after_expiration_date_rejected(policies_df: pd.DataFrame) -> None:
    # POL006 effective 2023-03-01 to 2024-02-29
    valid, invalid = validate_claims(
        _make_claim(policy_id="POL006", loss_date="2024-03-01"),
        policies_df,
    )
    assert valid.empty
    assert len(invalid) == 1
    assert (
        invalid.iloc[0]["VALIDATION_ERROR"]
        == "Loss date 01MAR2024 outside policy period 01MAR2023 - 29FEB2024"
    )


def test_loss_date_on_period_boundaries_accepted(policies_df: pd.DataFrame) -> None:
    feed = pd.concat(
        [
            _make_claim(claim_id="C_START", policy_id="POL001", loss_date="2023-06-01"),
            _make_claim(claim_id="C_END", policy_id="POL001", loss_date="2024-05-31"),
        ],
        ignore_index=True,
    )
    valid, invalid = validate_claims(feed, policies_df)
    assert len(valid) == 2
    assert invalid.empty


def test_claimed_amount_exceeds_sum_insured_rejected(policies_df: pd.DataFrame) -> None:
    # POL003 SUM_INSURED = 30000.0
    valid, invalid = validate_claims(
        _make_claim(policy_id="POL003", loss_date="2024-01-10", claimed_amount=30000.01),
        policies_df,
    )
    assert valid.empty
    assert len(invalid) == 1
    assert (
        invalid.iloc[0]["VALIDATION_ERROR"]
        == "Claimed amount $30,000.01 exceeds sum insured $30,000.00"
    )


def test_claimed_amount_equal_to_sum_insured_accepted(policies_df: pd.DataFrame) -> None:
    valid, invalid = validate_claims(
        _make_claim(policy_id="POL003", loss_date="2024-01-10", claimed_amount=30000.0),
        policies_df,
    )
    assert len(valid) == 1
    assert invalid.empty
