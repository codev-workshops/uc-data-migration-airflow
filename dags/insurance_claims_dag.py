"""Airflow DAG for daily insurance claims intake and processing.

Migrated from SAS source of truth:
`codev-workshops/ts-sas-legacy-analytics/Programs/Insurance/claims_processing.sas`
"""

from __future__ import annotations

import os
from datetime import date, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from airflow import DAG
from airflow.operators.email import EmailOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

try:
    from airflow.operators.empty import EmptyOperator
except ImportError:  # Airflow 2.0–2.2 compatibility
    from airflow.operators.dummy import DummyOperator as EmptyOperator

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = Path(os.environ.get("CLAIMS_DATA_DIR", REPO_ROOT / "data" / "sample"))
DEFAULT_OUTPUT_DIR = Path(os.environ.get("CLAIMS_OUTPUT_DIR", REPO_ROOT / "data" / "output"))
EMAIL_ONCALL = os.environ.get("CLAIMS_EMAIL_ONCALL", "siu-oncall@insurance.local")

# $CLMSTAT. format from Formats/insurance_formats.sas
CLMSTAT_FORMAT: dict[str, str] = {
    "NEW": "New",
    "OPEN": "Open",
    "INV": "Under Investigation",
    "ADJ": "Adjusting",
    "PEND": "Pending Approval",
    "APPR": "Approved",
    "DENY": "Denied",
    "PAID": "Paid",
    "CLOS": "Closed",
    "REOP": "Reopened",
    "SUSP": "Suspended",
    "LITI": "In Litigation",
}

FEED_COLUMNS = [
    "CLAIM_ID",
    "POLICY_ID",
    "CLAIMANT_ID",
    "LOSS_DATE",
    "CLAIMED_AMOUNT",
]

POLICY_LOOKUP_COLUMNS = [
    "POLICY_TYPE",
    "EFFECTIVE_DATE",
    "EXPIRATION_DATE",
    "SUM_INSURED",
    "DEDUCTIBLE",
]

CLAIMS_VALID_COLUMNS = FEED_COLUMNS + POLICY_LOOKUP_COLUMNS
CLAIMS_INVALID_COLUMNS = CLAIMS_VALID_COLUMNS + ["VALIDATION_ERROR"]

FRAUD_CHECK_COLUMNS = CLAIMS_VALID_COLUMNS + [
    "FRAUD_SCORE",
    "INDICATOR_FLAGS",
    "FRAUD_RISK",
]

FRAUD_ALERTS_COLUMNS = FRAUD_CHECK_COLUMNS + [
    "ALERT_REASON",
    "ALERT_DATE",
]

ADJUDICATED_COLUMNS = FRAUD_CHECK_COLUMNS + [
    "ADJUDICATION_RESULT",
    "ADJUDICATION_REASON",
    "APPROVED_AMOUNT",
]

REGISTER_COLUMNS = ADJUDICATED_COLUMNS + [
    "PROCESSING_DATE",
    "CLAIM_STATUS",
]


def parse_date(value: Any) -> date | None:
    """Convert ISO/date-like values to datetime.date (None on missing)."""
    if value is None or (isinstance(value, float) and np.isnan(value)) or pd.isna(value):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    return pd.to_datetime(text).date()


def format_date9(value: date) -> str:
    """Format a date in SAS date9. style (e.g., 15JAN2024)."""
    return value.strftime("%d%b%Y").upper()


def format_dollar18_2(value: float) -> str:
    """Format a numeric value in SAS dollar18.2 style (trimmed as used in catx)."""
    return f"${float(value):,.2f}"


def sas_catx(separator: str, *parts: Any) -> str:
    """Emulate SAS catx(): strip whitespace, omit blanks/missing, join with separator."""
    cleaned: list[str] = []
    for part in parts:
        if part is None:
            continue
        if isinstance(part, float) and np.isnan(part):
            continue
        if pd.isna(part):
            continue
        text = str(part).strip()
        if text:
            cleaned.append(text)
    return separator.join(cleaned)


def format_claim_status(code: Any) -> str:
    """Map ADJUDICATION_RESULT code through SAS $CLMSTAT. format."""
    if code is None or pd.isna(code):
        return "Unknown"
    return CLMSTAT_FORMAT.get(str(code).strip(), "Unknown")


def get_feed_name(proc_date: str | date) -> str:
    """Derive SAS feed dataset name CLAIMS_FEED_YYYYMMDD from proc_date."""
    dt = parse_date(proc_date)
    if dt is None:
        raise ValueError("proc_date is required")
    return f"CLAIMS_FEED_{dt.strftime('%Y%m%d')}"


def resolve_feed_path(data_dir: str | Path, proc_date: str | date) -> Path:
    """Resolve claims feed CSV path (supports lowercase or uppercase filename)."""
    base = Path(data_dir)
    feed_name = get_feed_name(proc_date)
    candidates = [
        base / f"{feed_name.lower()}.csv",
        base / f"{feed_name}.csv",
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return candidates[0]


def band_fraud_risk(score: Any) -> str:
    """Classify FRAUD_SCORE into HIGH (>=80), MEDIUM (>=50), or LOW (else/missing)."""
    if score is None or pd.isna(score):
        return "LOW"
    numeric = float(score)
    if numeric >= 80:
        return "HIGH"
    if numeric >= 50:
        return "MEDIUM"
    return "LOW"


def validate_claims(
    feed_df: pd.DataFrame,
    policies_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Step 1: Validate claims against active policies (mirrors SAS hash lookup)."""
    active_policies: dict[str, dict[str, Any]] = {}
    if not policies_df.empty:
        active = policies_df[policies_df["STATUS"].astype(str).str.strip().str.upper() == "ACTIVE"]
        for _, row in active.iterrows():
            active_policies[str(row["POLICY_ID"]).strip()] = {
                "POLICY_TYPE": str(row["POLICY_TYPE"]).strip(),
                "EFFECTIVE_DATE": parse_date(row["EFFECTIVE_DATE"]),
                "EXPIRATION_DATE": parse_date(row["EXPIRATION_DATE"]),
                "SUM_INSURED": float(row["SUM_INSURED"]),
                "DEDUCTIBLE": float(row["DEDUCTIBLE"]),
            }

    valid_rows: list[dict[str, Any]] = []
    invalid_rows: list[dict[str, Any]] = []

    for _, claim in feed_df.iterrows():
        claim_id = str(claim["CLAIM_ID"]).strip()
        policy_id = str(claim["POLICY_ID"]).strip()
        claimant_id = str(claim["CLAIMANT_ID"]).strip()
        loss_date = parse_date(claim["LOSS_DATE"])
        claimed_amount = float(claim["CLAIMED_AMOUNT"])

        base_row: dict[str, Any] = {
            "CLAIM_ID": claim_id,
            "POLICY_ID": policy_id,
            "CLAIMANT_ID": claimant_id,
            "LOSS_DATE": loss_date,
            "CLAIMED_AMOUNT": claimed_amount,
        }

        policy = active_policies.get(policy_id)
        if policy is None:
            invalid_rows.append(
                {
                    **base_row,
                    "POLICY_TYPE": None,
                    "EFFECTIVE_DATE": None,
                    "EXPIRATION_DATE": None,
                    "SUM_INSURED": np.nan,
                    "DEDUCTIBLE": np.nan,
                    "VALIDATION_ERROR": sas_catx(" ", "Policy not found or inactive:", policy_id),
                }
            )
            continue

        enriched = {**base_row, **policy}
        eff_date = policy["EFFECTIVE_DATE"]
        exp_date = policy["EXPIRATION_DATE"]
        sum_insured = policy["SUM_INSURED"]

        if loss_date is None or loss_date < eff_date or loss_date > exp_date:
            invalid_rows.append(
                {
                    **enriched,
                    "VALIDATION_ERROR": sas_catx(
                        " ",
                        "Loss date",
                        format_date9(loss_date) if loss_date else "",
                        "outside policy period",
                        format_date9(eff_date),
                        "-",
                        format_date9(exp_date),
                    ),
                }
            )
            continue

        if claimed_amount > sum_insured:
            invalid_rows.append(
                {
                    **enriched,
                    "VALIDATION_ERROR": sas_catx(
                        " ",
                        "Claimed amount",
                        format_dollar18_2(claimed_amount),
                        "exceeds sum insured",
                        format_dollar18_2(sum_insured),
                    ),
                }
            )
            continue

        valid_rows.append(enriched)

    valid_df = pd.DataFrame(valid_rows, columns=CLAIMS_VALID_COLUMNS)
    invalid_df = pd.DataFrame(invalid_rows, columns=CLAIMS_INVALID_COLUMNS)
    return valid_df, invalid_df


def screen_fraud(
    claims_valid_df: pd.DataFrame,
    fraud_indicators_df: pd.DataFrame,
    proc_date: str | date,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Step 2: Left join fraud indicators, band FRAUD_RISK, extract HIGH alerts."""
    alert_date = parse_date(proc_date)

    if claims_valid_df.empty:
        return (
            pd.DataFrame(columns=FRAUD_CHECK_COLUMNS),
            pd.DataFrame(columns=FRAUD_ALERTS_COLUMNS),
        )

    indicators = fraud_indicators_df[
        ["POLICY_ID", "CLAIMANT_ID", "FRAUD_SCORE", "INDICATOR_FLAGS"]
    ].copy()
    if not indicators.empty:
        indicators["POLICY_ID"] = indicators["POLICY_ID"].astype(str).str.strip()
        indicators["CLAIMANT_ID"] = indicators["CLAIMANT_ID"].astype(str).str.strip()
        indicators["FRAUD_SCORE"] = pd.to_numeric(indicators["FRAUD_SCORE"], errors="coerce")

    merged = claims_valid_df.merge(
        indicators,
        on=["POLICY_ID", "CLAIMANT_ID"],
        how="left",
    )
    merged["FRAUD_RISK"] = merged["FRAUD_SCORE"].apply(band_fraud_risk)
    fraud_check_df = merged[FRAUD_CHECK_COLUMNS].copy()

    high_risk = fraud_check_df[fraud_check_df["FRAUD_RISK"] == "HIGH"].copy()
    if high_risk.empty:
        fraud_alerts_df = pd.DataFrame(columns=FRAUD_ALERTS_COLUMNS)
    else:
        high_risk["ALERT_REASON"] = high_risk.apply(
            lambda r: sas_catx(
                "; ",
                sas_catx(" ", "Fraud score:", f"{int(round(float(r['FRAUD_SCORE'])))}")
                if not pd.isna(r["FRAUD_SCORE"])
                else "",
                r["INDICATOR_FLAGS"],
            ),
            axis=1,
        )
        high_risk["ALERT_DATE"] = alert_date
        fraud_alerts_df = high_risk[FRAUD_ALERTS_COLUMNS].reset_index(drop=True)

    return fraud_check_df.reset_index(drop=True), fraud_alerts_df


def adjudicate_claims(
    fraud_check_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Step 3: Apply SAS auto-adjudication rules to split AUTO_ADJUDICATED vs MANUAL_REVIEW."""
    auto_rows: list[dict[str, Any]] = []
    manual_rows: list[dict[str, Any]] = []

    for _, row in fraud_check_df.iterrows():
        record = row.to_dict()
        fraud_risk = record["FRAUD_RISK"]
        claimed_amount = float(record["CLAIMED_AMOUNT"])
        sum_insured = float(record["SUM_INSURED"])
        deductible = float(record["DEDUCTIBLE"])
        policy_type = str(record["POLICY_TYPE"]).strip()

        if fraud_risk == "HIGH":
            manual_rows.append(
                {
                    **record,
                    "ADJUDICATION_RESULT": "DENY",
                    "ADJUDICATION_REASON": "High fraud risk - SIU referral",
                    "APPROVED_AMOUNT": 0.0,
                }
            )
            continue

        if (
            fraud_risk == "LOW"
            and claimed_amount <= 5000
            and policy_type in ("AUTO", "HOME", "RENT")
        ):
            auto_rows.append(
                {
                    **record,
                    "ADJUDICATION_RESULT": "APPR",
                    "ADJUDICATION_REASON": "Auto-approved: low risk, small claim",
                    "APPROVED_AMOUNT": float(max(0.0, claimed_amount - deductible)),
                }
            )
            continue

        if (
            fraud_risk == "LOW"
            and claimed_amount <= sum_insured * 0.25
            and claimed_amount <= 50000
        ):
            auto_rows.append(
                {
                    **record,
                    "ADJUDICATION_RESULT": "APPR",
                    "ADJUDICATION_REASON": "Auto-approved: within 25% of sum insured",
                    "APPROVED_AMOUNT": float(max(0.0, claimed_amount - deductible)),
                }
            )
            continue

        pend_reason = sas_catx(
            "; ",
            "Medium fraud risk" if fraud_risk == "MEDIUM" else "",
            "Large claim" if claimed_amount > 50000 else "",
            "Exceeds 25% threshold" if claimed_amount > sum_insured * 0.25 else "",
        )
        manual_rows.append(
            {
                **record,
                "ADJUDICATION_RESULT": "PEND",
                "ADJUDICATION_REASON": pend_reason,
                "APPROVED_AMOUNT": np.nan,
            }
        )

    auto_df = pd.DataFrame(auto_rows, columns=ADJUDICATED_COLUMNS)
    manual_df = pd.DataFrame(manual_rows, columns=ADJUDICATED_COLUMNS)
    return auto_df, manual_df


def build_register_and_queue(
    auto_df: pd.DataFrame,
    manual_df: pd.DataFrame,
    proc_date: str | date,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Step 4: Combine auto-adjudicated and manual review claims, add PROCESSING_DATE & CLAIM_STATUS."""
    proc_dt = parse_date(proc_date)

    frames = [df for df in (auto_df, manual_df) if not df.empty]
    if frames:
        combined = pd.concat(frames, ignore_index=True)
    else:
        combined = pd.DataFrame(columns=ADJUDICATED_COLUMNS)

    combined["PROCESSING_DATE"] = proc_dt
    combined["CLAIM_STATUS"] = combined["ADJUDICATION_RESULT"].map(format_claim_status)
    claims_register_df = combined[REGISTER_COLUMNS].reset_index(drop=True)

    if manual_df.empty:
        review_queue_df = pd.DataFrame(columns=REGISTER_COLUMNS)
    else:
        queue = manual_df.copy()
        queue["PROCESSING_DATE"] = proc_dt
        queue["CLAIM_STATUS"] = queue["ADJUDICATION_RESULT"].map(format_claim_status)
        review_queue_df = queue[REGISTER_COLUMNS].reset_index(drop=True)

    return claims_register_df, review_queue_df


def _work_dir(output_dir: str | Path, proc_date: str) -> Path:
    path = Path(output_dir) / "_work" / proc_date
    path.mkdir(parents=True, exist_ok=True)
    return path


def _append_csv(df: pd.DataFrame, target_path: Path) -> Path:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    write_header = not target_path.exists()
    df.to_csv(target_path, mode="a" if not write_header else "w", header=write_header, index=False)
    return target_path


# ---------------------------------------------------------------------------
# Airflow Task Callables
# ---------------------------------------------------------------------------


def task_check_feed(
    proc_date: str,
    data_dir: str | Path = DEFAULT_DATA_DIR,
    **_: Any,
) -> str:
    """Verify CLAIMS_FEED_YYYYMMDD exists; raise FileNotFoundError like SAS %goto ABORT."""
    feed_name = get_feed_name(proc_date)
    feed_path = resolve_feed_path(data_dir, proc_date)
    if not feed_path.exists():
        raise FileNotFoundError(f"Claims feed RAW_INS.{feed_name} not found at {feed_path}")
    return str(feed_path)


def task_validate(
    proc_date: str,
    data_dir: str | Path = DEFAULT_DATA_DIR,
    output_dir: str | Path = DEFAULT_OUTPUT_DIR,
    **context: Any,
) -> dict[str, int]:
    """Read feed and policies CSVs, run Step 1 validation, persist WORK tables."""
    feed_path = resolve_feed_path(data_dir, proc_date)
    policies_path = Path(data_dir) / "policies.csv"

    feed_df = pd.read_csv(feed_path)
    policies_df = pd.read_csv(policies_path)

    valid_df, invalid_df = validate_claims(feed_df, policies_df)

    work = _work_dir(output_dir, proc_date)
    valid_df.to_csv(work / "claims_valid.csv", index=False)
    invalid_df.to_csv(work / "claims_invalid.csv", index=False)
    _append_csv(invalid_df, Path(output_dir) / "claims_invalid.csv")

    counts = {"nobs_new": len(valid_df), "nobs_invalid": len(invalid_df)}
    ti = context.get("ti")
    if ti is not None:
        ti.xcom_push(key="nobs_new", value=len(valid_df))
        ti.xcom_push(key="nobs_invalid", value=len(invalid_df))
    return counts


def task_fraud_screen(
    proc_date: str,
    data_dir: str | Path = DEFAULT_DATA_DIR,
    output_dir: str | Path = DEFAULT_OUTPUT_DIR,
    **context: Any,
) -> dict[str, int]:
    """Run Step 2 fraud screening against FRAUD_INDICATORS."""
    work = _work_dir(output_dir, proc_date)
    valid_df = pd.read_csv(work / "claims_valid.csv")
    if not valid_df.empty:
        for col in ("LOSS_DATE", "EFFECTIVE_DATE", "EXPIRATION_DATE"):
            valid_df[col] = valid_df[col].apply(parse_date)

    fraud_indicators_df = pd.read_csv(Path(data_dir) / "fraud_indicators.csv")
    fraud_check_df, fraud_alerts_df = screen_fraud(valid_df, fraud_indicators_df, proc_date)

    fraud_check_df.to_csv(work / "fraud_check.csv", index=False)
    fraud_alerts_df.to_csv(work / "fraud_alerts.csv", index=False)

    nobs_fraud = len(fraud_alerts_df)
    ti = context.get("ti")
    if ti is not None:
        ti.xcom_push(key="nobs_fraud", value=nobs_fraud)
    return {"nobs_fraud": nobs_fraud}


def task_adjudicate(
    proc_date: str,
    output_dir: str | Path = DEFAULT_OUTPUT_DIR,
    **context: Any,
) -> dict[str, int]:
    """Run Step 3 auto-adjudication rules."""
    work = _work_dir(output_dir, proc_date)
    fraud_check_df = pd.read_csv(work / "fraud_check.csv")
    if not fraud_check_df.empty:
        for col in ("LOSS_DATE", "EFFECTIVE_DATE", "EXPIRATION_DATE"):
            fraud_check_df[col] = fraud_check_df[col].apply(parse_date)

    auto_df, manual_df = adjudicate_claims(fraud_check_df)
    register_df, review_queue_df = build_register_and_queue(auto_df, manual_df, proc_date)

    auto_df.to_csv(work / "auto_adjudicated.csv", index=False)
    manual_df.to_csv(work / "manual_review.csv", index=False)
    register_df.to_csv(work / "claims_combined.csv", index=False)
    review_queue_df.to_csv(work / "claims_review_queue.csv", index=False)

    counts = {"nobs_auto": len(auto_df), "nobs_review": len(manual_df)}
    ti = context.get("ti")
    if ti is not None:
        ti.xcom_push(key="nobs_auto", value=len(auto_df))
        ti.xcom_push(key="nobs_review", value=len(manual_df))
    return counts


def task_load_register(
    proc_date: str,
    output_dir: str | Path = DEFAULT_OUTPUT_DIR,
    **_: Any,
) -> str:
    """Append WORK.CLAIMS_COMBINED to STG_INS.CLAIMS_REGISTER."""
    work = _work_dir(output_dir, proc_date)
    register_df = pd.read_csv(work / "claims_combined.csv")
    target = _append_csv(register_df, Path(output_dir) / "claims_register.csv")
    return str(target)


def task_load_review_queue(
    proc_date: str,
    output_dir: str | Path = DEFAULT_OUTPUT_DIR,
    **_: Any,
) -> str:
    """Append WORK.MANUAL_REVIEW to STG_INS.CLAIMS_REVIEW_QUEUE."""
    work = _work_dir(output_dir, proc_date)
    review_df = pd.read_csv(work / "claims_review_queue.csv")
    target = _append_csv(review_df, Path(output_dir) / "claims_review_queue.csv")
    return str(target)


def task_fraud_alert_branch(
    proc_date: str,
    output_dir: str | Path = DEFAULT_OUTPUT_DIR,
    **context: Any,
) -> str:
    """Branch to load_fraud_alerts if nobs_fraud > 0, else skip_fraud_alert."""
    ti = context.get("ti")
    nobs_fraud = ti.xcom_pull(task_ids="fraud_screen", key="nobs_fraud") if ti is not None else None
    if nobs_fraud is None:
        work = _work_dir(output_dir, proc_date)
        alerts_path = work / "fraud_alerts.csv"
        nobs_fraud = len(pd.read_csv(alerts_path)) if alerts_path.exists() else 0
    return "load_fraud_alerts" if int(nobs_fraud) > 0 else "skip_fraud_alert"


def task_load_fraud_alerts(
    proc_date: str,
    output_dir: str | Path = DEFAULT_OUTPUT_DIR,
    **_: Any,
) -> str:
    """Append WORK.FRAUD_ALERTS to STG_INS.FRAUD_ALERTS."""
    work = _work_dir(output_dir, proc_date)
    alerts_df = pd.read_csv(work / "fraud_alerts.csv")
    target = _append_csv(alerts_df, Path(output_dir) / "fraud_alerts.csv")
    return str(target)


def run_pipeline(
    proc_date: str,
    data_dir: str | Path = DEFAULT_DATA_DIR,
    output_dir: str | Path = DEFAULT_OUTPUT_DIR,
) -> dict[str, Any]:
    """Execute all DAG task callables in order for local/test runs."""
    task_check_feed(proc_date=proc_date, data_dir=data_dir)
    val_counts = task_validate(proc_date=proc_date, data_dir=data_dir, output_dir=output_dir)
    fraud_counts = task_fraud_screen(proc_date=proc_date, data_dir=data_dir, output_dir=output_dir)
    adj_counts = task_adjudicate(proc_date=proc_date, output_dir=output_dir)
    register_path = task_load_register(proc_date=proc_date, output_dir=output_dir)
    review_path = task_load_review_queue(proc_date=proc_date, output_dir=output_dir)
    branch = task_fraud_alert_branch(proc_date=proc_date, output_dir=output_dir)

    fraud_alerts_path = None
    siu_email_triggered = False
    if branch == "load_fraud_alerts":
        fraud_alerts_path = task_load_fraud_alerts(proc_date=proc_date, output_dir=output_dir)
        siu_email_triggered = True

    return {
        **val_counts,
        **fraud_counts,
        **adj_counts,
        "branch": branch,
        "siu_email_triggered": siu_email_triggered,
        "claims_register_path": register_path,
        "claims_review_queue_path": review_path,
        "fraud_alerts_path": fraud_alerts_path,
        "claims_invalid_path": str(Path(output_dir) / "claims_invalid.csv"),
    }


# ---------------------------------------------------------------------------
# Airflow DAG Definition
# ---------------------------------------------------------------------------

default_args = {
    "owner": "insurance-analytics",
    "depends_on_past": False,
    "email": [EMAIL_ONCALL],
    "email_on_failure": True,
    "email_on_retry": False,
}

with DAG(
    dag_id="insurance_claims_processing",
    description="Daily insurance claims intake, validation, fraud screening, and auto-adjudication",
    default_args=default_args,
    schedule_interval="0 8 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["insurance", "claims", "sas-migration"],
) as dag:
    check_feed = PythonOperator(
        task_id="check_feed",
        python_callable=task_check_feed,
        op_kwargs={"proc_date": "{{ ds }}"},
    )

    validate = PythonOperator(
        task_id="validate",
        python_callable=task_validate,
        op_kwargs={"proc_date": "{{ ds }}"},
    )

    fraud_screen = PythonOperator(
        task_id="fraud_screen",
        python_callable=task_fraud_screen,
        op_kwargs={"proc_date": "{{ ds }}"},
    )

    adjudicate = PythonOperator(
        task_id="adjudicate",
        python_callable=task_adjudicate,
        op_kwargs={"proc_date": "{{ ds }}"},
    )

    load_register = PythonOperator(
        task_id="load_register",
        python_callable=task_load_register,
        op_kwargs={"proc_date": "{{ ds }}"},
    )

    load_review_queue = PythonOperator(
        task_id="load_review_queue",
        python_callable=task_load_review_queue,
        op_kwargs={"proc_date": "{{ ds }}"},
    )

    fraud_alert_branch = BranchPythonOperator(
        task_id="fraud_alert_branch",
        python_callable=task_fraud_alert_branch,
        op_kwargs={"proc_date": "{{ ds }}"},
    )

    load_fraud_alerts = PythonOperator(
        task_id="load_fraud_alerts",
        python_callable=task_load_fraud_alerts,
        op_kwargs={"proc_date": "{{ ds }}"},
    )

    send_siu_alert = EmailOperator(
        task_id="send_siu_alert",
        to=EMAIL_ONCALL,
        subject=(
            "SIU ALERT: {{ ti.xcom_pull(task_ids='fraud_screen', key='nobs_fraud') }} "
            "high-risk claims on {{ ds }}"
        ),
        html_content=(
            "{{ ti.xcom_pull(task_ids='fraud_screen', key='nobs_fraud') }} "
            "claims flagged for SIU review. See STG_INS.FRAUD_ALERTS."
        ),
    )

    skip_fraud_alert = EmptyOperator(task_id="skip_fraud_alert")

    check_feed >> validate >> fraud_screen >> adjudicate >> [
        load_register,
        load_review_queue,
        fraud_alert_branch,
    ]
    fraud_alert_branch >> load_fraud_alerts >> send_siu_alert
    fraud_alert_branch >> skip_fraud_alert
