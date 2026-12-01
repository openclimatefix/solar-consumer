"""
Unit Tests for fetch_gb_data.py

Tests cover:
1. Direct fetch returns all GSP IDs from pvlive.gsp_ids
2. Deprecated IDs absent from pvlive.gsp_ids are not fetched
"""
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pandas as pd

from solar_consumer.data.fetch_gb_data import fetch_gb_data_historic

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_gsp_df(generation_mw: float, n_rows: int = 3) -> pd.DataFrame:
    """Return a minimal PVLive-style DataFrame with n_rows of data."""
    datetimes = pd.date_range("2025-01-14 06:00", periods=n_rows, freq="30min", tz="UTC")
    return pd.DataFrame(
        {
            "datetime_gmt": datetimes,
            "generation_mw": [generation_mw] * n_rows,
            "installedcapacity_mwp": [100.0] * n_rows,
            "capacity_mwp": [90.0] * n_rows,
            "updated_gmt": [datetime(2025, 1, 14, 8, 0, tzinfo=UTC)] * n_rows,
        }
    )


def _mock_pvlive(gsp_ids: list, between_side_effect) -> MagicMock:
    """Return a configured mock PVLive instance."""
    mock = MagicMock()
    mock.gsp_ids = gsp_ids
    mock.between.side_effect = between_side_effect
    return mock


# ---------------------------------------------------------------------------
# 1. test_direct_fetch
# ---------------------------------------------------------------------------

def test_direct_fetch(monkeypatch):
    """
    1. The loop iterates exactly over pvlive.gsp_ids.
    All returned IDs should appear in the output.
    """
    source_df = _make_gsp_df(generation_mw=5.0)

    def mock_between(**kwargs):
        return source_df.copy()

    # PVLive returns exactly IDs 0, 1, 2, 3.
    mock_pvl = _mock_pvlive(gsp_ids=[0, 1, 2, 3], between_side_effect=mock_between)

    monkeypatch.delenv("UK_PVLIVE_MAX_GSP_ID", raising=False)
    with patch("solar_consumer.data.fetch_gb_data.PVLive", return_value=mock_pvl):
        df = fetch_gb_data_historic(regime="in-day")

    assert set(df["gsp_id"].unique()) == {0, 1, 2, 3}
    assert (df["solar_generation_kw"] == 5_000.0).all()


# ---------------------------------------------------------------------------
# 2. test_deprecated_ids_are_skipped
# ---------------------------------------------------------------------------

def test_deprecated_ids_are_skipped(monkeypatch):
    """
    2. Deprecated IDs absent from pvlive.gsp_ids are not fetched: they are never iterated — they do not appear in the output.
    """
    source_df = _make_gsp_df(generation_mw=1.0)

    def mock_between(**kwargs):
        return source_df.copy()

    # PVLive omits IDs 4 and 5 (they no longer exist in its registry).
    mock_pvl = _mock_pvlive(gsp_ids=[0, 1, 2, 3, 6], between_side_effect=mock_between)

    monkeypatch.delenv("UK_PVLIVE_MAX_GSP_ID", raising=False)
    with patch("solar_consumer.data.fetch_gb_data.PVLive", return_value=mock_pvl):
        df = fetch_gb_data_historic(regime="in-day")

    returned_ids = set(df["gsp_id"].unique())
    # 4 and 5 are not in gsp_ids — must be absent.
    assert 4 not in returned_ids, "GSP ID 4 should be absent (not in pvlive.gsp_ids)"
    assert 5 not in returned_ids, "GSP ID 5 should be absent (not in pvlive.gsp_ids)"
    # The IDs PVLive returned should all be present.
    assert {0, 1, 2, 3, 6}.issubset(returned_ids)
