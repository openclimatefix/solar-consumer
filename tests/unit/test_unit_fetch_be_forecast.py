import re
from unittest.mock import patch

import pandas as pd
import requests
from freezegun import freeze_time

from solar_consumer.data.fetch_be_data import (
    BASE_URL_FORECAST,
    REQUEST_LIMIT,
    _fetch_records_time_window,
    fetch_be_data,
)

pytest_plugins = ["requests_mock"]


# Helper utilities
def load_mock_response(filename: str) -> str:
    """
    Load a mocked Elia API response from disk.

    Args:
        filename: JSON file name under tests/unit/mock/responses/

    Returns:
        Raw JSON string
    """
    path = f"tests/unit/mock/responses/{filename}"
    with open(path, "r") as f:
        return f.read()


def build_mocked_session(requests_mock) -> requests.Session:
    """
    Build a real requests.Session wired to requests-mock.

    This allows the production code to use its normal session-based
    logic while still hitting mocked HTTP responses.
    """
    session = requests.Session()
    session.mount("https://", requests_mock._adapter)
    return session


# Unit test: national + regional records (pagination covered)
@freeze_time("2026-01-18T10:00:00Z")
def test_fetch_be_forecast_mixed_regions(requests_mock):
    """
    Validate successful forecast ingestion with:
    - mocked Elia API URL
    - national + regional records
    - MW -> kW conversion
    - cursor-based pagination termination
    """

    # Simulate cursor-based pagination:
    # 1) First request returns data
    # 2) Second request returns an empty page to stop the loop
    requests_mock.get(
        BASE_URL_FORECAST,
        [
            {
                "text": load_mock_response("elia_be_mixed_regions.json"),
                "status_code": 200,
            },
            {
                "json": {"results": []},
                "status_code": 200,
            },
        ],
    )

    session = build_mocked_session(requests_mock)

    # Force the fetcher to use the mocked session
    with patch(
        "solar_consumer.data.fetch_be_data._build_session",
        return_value=session,
    ):
        df = fetch_be_data(historic_or_forecast="forecast")

    # Basic sanity checks
    assert not df.empty
    assert len(df) == 2

    expected_columns = {
        "target_datetime_utc",
        "solar_generation_kw",
        "region",
        "forecast_type",
        "capacity_kw",
    }
    assert expected_columns.issubset(df.columns)

    # MW -> kW conversion
    assert df.loc[df["region"] == "belgium", "solar_generation_kw"].iloc[0] == 1200
    assert df.loc[df["region"] == "flanders", "solar_generation_kw"].iloc[0] == 300

    # Static metadata
    assert (df["forecast_type"] == "most_recent").all()

    # Rolling window sanity check
    now_utc = pd.Timestamp("2026-01-18T10:00:00Z")
    one_day_ago = now_utc - pd.Timedelta(days=1)

    assert df["target_datetime_utc"].min() >= one_day_ago
    assert df["target_datetime_utc"].max() <= now_utc


# Unit test: empty API response
def test_fetch_be_forecast_empty_response(requests_mock):
    """
    Ensure an empty API response results in:
    - an empty DataFrame
    - correct output schema
    """

    requests_mock.get(
        BASE_URL_FORECAST,
        text=load_mock_response("elia_be_empty.json"),
        status_code=200,
    )

    session = build_mocked_session(requests_mock)

    with patch(
        "solar_consumer.data.fetch_be_data._build_session",
        return_value=session,
    ):
        df = fetch_be_data(historic_or_forecast="forecast")

    assert df.empty
    assert list(df.columns) == [
        "target_datetime_utc",
        "solar_generation_kw",
        "region",
        "forecast_type",
        "capacity_kw",
    ]


# Unit test: malformed / unexpected payload
def test_fetch_be_forecast_invalid_payload(requests_mock):
    """
    Ensure unexpected / malformed payloads do not crash the fetcher
    and result in an empty DataFrame.
    """

    requests_mock.get(
        BASE_URL_FORECAST,
        text=load_mock_response("elia_be_invalid.json"),
        status_code=200,
    )

    session = build_mocked_session(requests_mock)

    with patch(
        "solar_consumer.data.fetch_be_data._build_session",
        return_value=session,
    ):
        df = fetch_be_data(historic_or_forecast="forecast")

    assert df.empty


# Unit test: API timeout / retry handling
def test_fetch_be_forecast_timeout(requests_mock):
    """
    Validate ReadTimeout handling without entering an infinite loop.

    Scenario:
    - First request raises ReadTimeout
    - Second request returns an empty page
    - Pagination loop terminates naturally
    """

    requests_mock.get(
        BASE_URL_FORECAST,
        [
            {"exc": requests.exceptions.ReadTimeout},
            {"json": {"results": []}, "status_code": 200},
        ],
    )

    session = build_mocked_session(requests_mock)

    with patch(
        "solar_consumer.data.fetch_be_data._build_session",
        return_value=session,
    ):
        df = fetch_be_data(historic_or_forecast="forecast")

    assert df.empty


class FakeExploreSession:
    """Emulates the `where`, `order_by=datetime desc` and `limit` parameters of the Explore API."""

    def __init__(self, records: list[dict]):
        self.records = records
        self.calls = 0

    def get(self, url, params, timeout):
        self.calls += 1
        start, end = (pd.Timestamp(t) for t in re.findall(r'"([^"]+)"', params["where"]))
        rows = [r for r in self.records if start <= pd.Timestamp(r["datetime"]) <= end]
        rows.sort(key=lambda r: r["datetime"], reverse=True)
        response = type("Response", (), {})()
        response.raise_for_status = lambda: None
        response.json = lambda: {"results": rows[: params["limit"]]}
        return response


# Unit test: pages that end inside a timestamp
def test_fetch_records_time_window_timestamps_split_across_pages():
    """
    Every timestamp has one record per region. REQUEST_LIMIT is not a multiple of the
    number of regions, so pages end inside a timestamp. All records must be returned once.
    """
    regions = ["Belgium", "Flanders", "Wallonia", "Brussels"]
    assert REQUEST_LIMIT % len(regions) != 0

    end = pd.Timestamp("2026-01-18T10:00:00Z")
    timestamps = pd.date_range(end - pd.Timedelta(hours=23, minutes=45), end, freq="15min")
    server = [
        {"datetime": t.strftime("%Y-%m-%dT%H:%M:%S+00:00"), "region": region, "realtime": 1.0}
        for t in timestamps
        for region in regions
    ]
    assert len(server) == 384

    session = FakeExploreSession(server)
    with patch("solar_consumer.data.fetch_be_data._build_session", return_value=session):
        records = _fetch_records_time_window(
            timestamps[0].to_pydatetime(), end.to_pydatetime(), BASE_URL_FORECAST
        )

    keys = [(r["datetime"], r["region"]) for r in records]
    assert len(keys) == len(set(keys)) == 384
    assert set(keys) == {(r["datetime"], r["region"]) for r in server}
