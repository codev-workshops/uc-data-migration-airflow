# Insurance Claims Processing — Data Lineage

Source of truth: `codev-workshops/ts-sas-legacy-analytics/Programs/Insurance/claims_processing.sas`
Target Airflow DAG: `dags/insurance_claims_dag.py` (`insurance_claims_processing`)
Formats reference: `codev-workshops/ts-sas-legacy-analytics/Formats/insurance_formats.sas` (`$CLMSTAT.`)

## End-to-End Lineage Diagram

```mermaid
flowchart LR
    subgraph Inputs["Inputs (RAW_INS / TERA_DW)"]
        direction TB
        IN_FEED["<b>RAW_INS.CLAIMS_FEED_YYYYMMDD</b><br/>CLAIM_ID, POLICY_ID, CLAIMANT_ID,<br/>LOSS_DATE (date), CLAIMED_AMOUNT (num)"]
        IN_POL["<b>RAW_INS.POLICIES</b><br/><i>WHERE STATUS = 'ACTIVE'</i><br/>POLICY_ID (key), POLICY_TYPE ($10),<br/>EFFECTIVE_DATE / EXPIRATION_DATE (date9.),<br/>SUM_INSURED / DEDUCTIBLE (num8)"]
        IN_FRAUD["<b>TERA_DW.FRAUD_INDICATORS</b><br/>POLICY_ID, CLAIMANT_ID,<br/>FRAUD_SCORE (num),<br/>INDICATOR_FLAGS (char)"]
    end

    subgraph Transformations["Transformations (SAS Steps → Airflow Tasks)"]
        direction TB
        T_CHECK["<b>check_feed</b><br/>Verify RAW_INS.CLAIMS_FEED_YYYYMMDD exists<br/>(missing → fail / %goto ABORT)"]
        T_VAL["<b>Step 1: validate</b><br/>Hash lookup on POLICY_ID (ACTIVE)<br/>1. Policy not found/inactive<br/>2. LOSS_DATE outside EFFECTIVE–EXPIRATION<br/>3. CLAIMED_AMOUNT &gt; SUM_INSURED<br/>→ WORK.CLAIMS_INVALID (VALIDATION_ERROR $200)<br/>→ WORK.CLAIMS_VALID"]
        T_FRAUD["<b>Step 2: fraud_screen</b><br/>Left join on (POLICY_ID, CLAIMANT_ID)<br/>FRAUD_RISK ($6):<br/>HIGH (&ge;80) / MEDIUM (&ge;50) / LOW (else or missing)<br/>HIGH rows → WORK.FRAUD_ALERTS<br/>(ALERT_REASON, ALERT_DATE)"]
        T_ADJ["<b>Step 3: adjudicate</b><br/>1. HIGH → DENY + MANUAL_REVIEW (APPROVED=0)<br/>2. LOW &amp; &le;5000 &amp; AUTO/HOME/RENT → APPR<br/>3. LOW &amp; &le;25% SUM_INSURED &amp; &le;50000 → APPR<br/>   APPROVED_AMOUNT = max(0, CLAIMED − DEDUCTIBLE)<br/>4. Else → PEND + MANUAL_REVIEW (APPROVED=missing)"]
        T_LOAD["<b>Step 4: load</b><br/>load_register: CLAIMS_COMBINED → CLAIMS_REGISTER<br/>load_review_queue: MANUAL_REVIEW → CLAIMS_REVIEW_QUEUE<br/>fraud_alert_branch: if nobs_fraud &gt; 0 →<br/>load_fraud_alerts + send_siu_alert (%sendmail)<br/>else → skip_fraud_alert"]
    end

    subgraph Outputs["Outputs (STG_INS)"]
        direction TB
        OUT_INVALID["<b>WORK.CLAIMS_INVALID</b><br/>Rejected claims +<br/>VALIDATION_ERROR ($200)"]
        OUT_REG["<b>STG_INS.CLAIMS_REGISTER</b><br/>All valid claim + policy fields +<br/>FRAUD_SCORE, FRAUD_RISK ($6),<br/>ADJUDICATION_RESULT ($20),<br/>ADJUDICATION_REASON ($200),<br/>APPROVED_AMOUNT (num8),<br/>PROCESSING_DATE (date9.),<br/>CLAIM_STATUS ($CLMSTAT.)"]
        OUT_REV["<b>STG_INS.CLAIMS_REVIEW_QUEUE</b><br/>Same schema as CLAIMS_REGISTER<br/>(PEND and DENY rows only)"]
        OUT_ALERT["<b>STG_INS.FRAUD_ALERTS</b><br/>High-risk fraud rows +<br/>ALERT_REASON (char),<br/>ALERT_DATE (date9.)"]
        OUT_EMAIL["<b>SIU Email Alert</b><br/>(%sendmail → EmailOperator)<br/>Gated on nobs_fraud &gt; 0"]
    end

    IN_FEED --> T_CHECK
    T_CHECK --> T_VAL
    IN_POL --> T_VAL
    T_VAL -->|Invalid rows| OUT_INVALID
    T_VAL -->|WORK.CLAIMS_VALID| T_FRAUD
    IN_FRAUD --> T_FRAUD
    T_FRAUD -->|WORK.FRAUD_CHECK| T_ADJ
    T_FRAUD -->|WORK.FRAUD_ALERTS| T_LOAD
    T_ADJ -->|WORK.AUTO_ADJUDICATED &amp; WORK.MANUAL_REVIEW| T_LOAD
    T_LOAD -->|load_register| OUT_REG
    T_LOAD -->|load_review_queue| OUT_REV
    T_LOAD -->|load_fraud_alerts| OUT_ALERT
    T_LOAD -->|send_siu_alert| OUT_EMAIL
```

## Field-Level Lineage & Mapping Table

| Source Table.Field | SAS Type / Format | Transformation Rule | Target Table(s) | Target Field | Python / Target Type |
| --- | --- | --- | --- | --- | --- |
| `RAW_INS.CLAIMS_FEED_YYYYMMDD.CLAIM_ID` | char | Pass-through | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `CLAIM_ID` | `str` (`object`) |
| `RAW_INS.CLAIMS_FEED_YYYYMMDD.POLICY_ID` | char | Pass-through; hash lookup key against `RAW_INS.POLICIES` and join key against `TERA_DW.FRAUD_INDICATORS` | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `POLICY_ID` | `str` (`object`) |
| `RAW_INS.CLAIMS_FEED_YYYYMMDD.CLAIMANT_ID` | char | Pass-through; join key against `TERA_DW.FRAUD_INDICATORS` | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `CLAIMANT_ID` | `str` (`object`) |
| `RAW_INS.CLAIMS_FEED_YYYYMMDD.LOSS_DATE` | num (`date9.`) | Validated against `[EFFECTIVE_DATE, EXPIRATION_DATE]`; pass-through | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `LOSS_DATE` | `datetime.date` |
| `RAW_INS.CLAIMS_FEED_YYYYMMDD.CLAIMED_AMOUNT` | num8 (`dollar18.2`) | Validated `<= SUM_INSURED`; used in adjudication thresholds and `APPROVED_AMOUNT`; pass-through | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `CLAIMED_AMOUNT` | `float` (`float64`) |
| `RAW_INS.POLICIES.POLICY_TYPE` | char (`$10`) | Hash lookup where `STATUS = 'ACTIVE'`; checked for `('AUTO','HOME','RENT')` in small-claim rule | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `POLICY_TYPE` | `str` (`object`, `None` if policy missing) |
| `RAW_INS.POLICIES.EFFECTIVE_DATE` | num (`date9.`) | Hash lookup where `STATUS = 'ACTIVE'`; lower bound for `LOSS_DATE` check | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `EFFECTIVE_DATE` | `datetime.date` (`None` if policy missing) |
| `RAW_INS.POLICIES.EXPIRATION_DATE` | num (`date9.`) | Hash lookup where `STATUS = 'ACTIVE'`; upper bound for `LOSS_DATE` check | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `EXPIRATION_DATE` | `datetime.date` (`None` if policy missing) |
| `RAW_INS.POLICIES.SUM_INSURED` | num8 | Hash lookup where `STATUS = 'ACTIVE'`; upper bound for `CLAIMED_AMOUNT` and `0.25 * SUM_INSURED` rule | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `SUM_INSURED` | `float` (`float64`, `NaN` if policy missing) |
| `RAW_INS.POLICIES.DEDUCTIBLE` | num8 | Hash lookup where `STATUS = 'ACTIVE'`; subtracted in `max(0, CLAIMED_AMOUNT - DEDUCTIBLE)` | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS`, `CLAIMS_INVALID` | `DEDUCTIBLE` | `float` (`float64`, `NaN` if policy missing) |
| *(Derived in Step 1)* | char (`$200`) | First failing rule via `catx(' ', ...)`: policy missing/inactive, loss date outside `date9.` period, or claimed amount exceeding `dollar18.2` sum insured | `WORK.CLAIMS_INVALID` | `VALIDATION_ERROR` | `str` (`object`) |
| `TERA_DW.FRAUD_INDICATORS.FRAUD_SCORE` | num | Left join on `(POLICY_ID, CLAIMANT_ID)`; missing if no indicator row | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS` | `FRAUD_SCORE` | `float` (`float64`, `NaN` if unmatched) |
| `TERA_DW.FRAUD_INDICATORS.INDICATOR_FLAGS` | char | Left join on `(POLICY_ID, CLAIMANT_ID)`; included in `ALERT_REASON` for HIGH risk | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS` | `INDICATOR_FLAGS` | `str` (`object`, `None`/`NaN` if unmatched) |
| *(Derived in Step 2)* | char (`$6`) | `>= 80` → `'HIGH'`; `>= 50` → `'MEDIUM'`; else (including missing `.` / `NaN`) → `'LOW'` | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE`, `FRAUD_ALERTS` | `FRAUD_RISK` | `str` (`object`) |
| *(Derived in Step 2)* | char | `catx('; ', catx(' ', 'Fraud score:', put(FRAUD_SCORE, 4.)), INDICATOR_FLAGS)` for `FRAUD_RISK = 'HIGH'` | `STG_INS.FRAUD_ALERTS` | `ALERT_REASON` | `str` (`object`) |
| `proc_date` (`{{ ds }}`) | num (`date9.`) | `"&proc_date"d` for `FRAUD_RISK = 'HIGH'` | `STG_INS.FRAUD_ALERTS` | `ALERT_DATE` | `datetime.date` |
| *(Derived in Step 3)* | char (`$20`) | `'DENY'` (HIGH), `'APPR'` (LOW small claim or LOW within 25% & `<= 50000`), `'PEND'` (all else) | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE` | `ADJUDICATION_RESULT` | `str` (`object`) |
| *(Derived in Step 3)* | char (`$200`) | Fixed reason for `DENY`/`APPR`; for `PEND`, `catx('; ', ...)` of `'Medium fraud risk'`, `'Large claim'`, `'Exceeds 25% threshold'` | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE` | `ADJUDICATION_REASON` | `str` (`object`) |
| *(Derived in Step 3)* | num8 | `0` for `DENY`; `max(0, CLAIMED_AMOUNT - DEDUCTIBLE)` for `APPR`; `.` (`NaN`) for `PEND` | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE` | `APPROVED_AMOUNT` | `float` (`float64`, `NaN` for `PEND`) |
| `proc_date` (`{{ ds }}`) | num (`date9.`) | `"&proc_date"d` assigned in Step 4 (`CLAIMS_COMBINED`) | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE` | `PROCESSING_DATE` | `datetime.date` |
| `ADJUDICATION_RESULT` | char (`$CLMSTAT.`) | Mapped via `$CLMSTAT.` format (`'APPR'` → `'Approved'`, `'PEND'` → `'Pending Approval'`, `'DENY'` → `'Denied'`, etc.) | `CLAIMS_REGISTER`, `CLAIMS_REVIEW_QUEUE` | `CLAIM_STATUS` | `str` (`object`) |

## SAS-to-Python Type & Format Conversion Notes

- **SAS Dates → `datetime.date`**: SAS stores dates as numeric days since `1960-01-01` and applies display formats such as `date9.` (`15JAN2024`). In Python/pandas, dates are parsed to `datetime.date` (serialized as ISO `YYYY-MM-DD` in CSVs). The `date9.` format (`%d%b%Y` uppercased, e.g., `15JAN2024`) is applied only when rendering `VALIDATION_ERROR` strings to match SAS `put(..., date9.)`.
- **SAS Missing Values (`.` / blank) → `None` / `NaN`**:
  - Numeric missing (`.`) maps to `float('nan')` / `pd.NA` (`NaN` in pandas `float64` columns, e.g., `FRAUD_SCORE` on unmatched left joins and `APPROVED_AMOUNT` on `PEND` rows).
  - In SAS, `.` evaluates as less than every finite number, so `FRAUD_SCORE >= 80` and `FRAUD_SCORE >= 50` are both false and missing scores fall through to `FRAUD_RISK = 'LOW'`. Python/pandas mirrors this because `NaN >= 80` and `NaN >= 50` are both `False`.
  - Character missing (`''`) maps to `None` / `NaN`; `catx` skips empty or null arguments before joining with the delimiter.
- **SAS Display Formats (`dollar18.2`, `date9.`, `4.`, `$CLMSTAT.`)**:
  - `dollar18.2` and `date9.` are display-only formats in SAS (underlying values remain numeric). In Python, numeric values remain `float` and dates remain `datetime.date`; formatted strings are generated only where SAS explicitly calls `put(...)` inside `VALIDATION_ERROR` and `ALERT_REASON`.
  - `$CLMSTAT.` (defined in `Formats/insurance_formats.sas`) maps status codes to human-readable labels for `CLAIM_STATUS` (`APPR` → `Approved`, `PEND` → `Pending Approval`, `DENY` → `Denied`, `OTHER` → `Unknown`), while `ADJUDICATION_RESULT` retains the raw code.
