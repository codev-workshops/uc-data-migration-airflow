"""Shared pytest fixtures for insurance claims DAG tests."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
DAGS_DIR = REPO_ROOT / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))


@pytest.fixture(scope="session")
def repo_root() -> Path:
    return REPO_ROOT


@pytest.fixture(scope="session")
def sample_data_dir() -> Path:
    return REPO_ROOT / "data" / "sample"


@pytest.fixture(scope="session")
def expected_dir() -> Path:
    return REPO_ROOT / "tests" / "expected"


@pytest.fixture(scope="session")
def proc_date() -> str:
    return "2024-01-15"


@pytest.fixture
def claims_feed_df(sample_data_dir: Path) -> pd.DataFrame:
    return pd.read_csv(sample_data_dir / "claims_feed_20240115.csv")


@pytest.fixture
def policies_df(sample_data_dir: Path) -> pd.DataFrame:
    return pd.read_csv(sample_data_dir / "policies.csv")


@pytest.fixture
def fraud_indicators_df(sample_data_dir: Path) -> pd.DataFrame:
    return pd.read_csv(sample_data_dir / "fraud_indicators.csv")
