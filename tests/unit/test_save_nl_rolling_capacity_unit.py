from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest

from solar_consumer.save.data_platform.save_generation import save_generation_to_data_platform

# the NedNL capacity already stored in the data platform, 20 GW
STORED_CAPACITY_WATTS = 20_000_000_000
# the rolling capacity already stored in the metadata, 15 GW
STORED_ROLLING_CAPACITY_WATTS = 15_000_000_000

TIMESTAMPS = [
    pd.to_datetime("2025-06-01T11:00:00Z"),
    pd.to_datetime("2025-06-01T12:00:00Z"),
    pd.to_datetime("2025-06-01T13:00:00Z"),
]


def make_mock_client(rolling_capacity_watts: float | None) -> AsyncMock:
    """A data platform client with the national NL location."""
    mock_client = AsyncMock()

    mock_observer = MagicMock()
    mock_observer.observer_name = "nednl"
    mock_client.list_observers.return_value = MagicMock(observers=[mock_observer])

    metadata = {
        "region_id": {"string_value": "", "number_value": 0},
        "country": {"string_value": "nl", "number_value": 0},
    }
    if rolling_capacity_watts is not None:
        metadata["rolling_capacity_watts"] = {
            "string_value": "",
            "number_value": rolling_capacity_watts,
        }

    mock_location_response = MagicMock()
    mock_location_response.to_dict.return_value = {
        "locations": [
            {
                "location_uuid": "nl-uuid",
                "location_name": "nl_national",
                "energy_source": "SOLAR",
                "metadata": metadata,
                "effective_capacity_watts": STORED_CAPACITY_WATTS,
            }
        ]
    }
    mock_client.list_locations.return_value = mock_location_response

    return mock_client


def make_nl_data(generation_kw: list[float], capacity_kw: float) -> pd.DataFrame:
    """National NL generation as NedNL gives it to us."""
    return pd.DataFrame(
        {
            "target_datetime_utc": TIMESTAMPS,
            "solar_generation_kw": generation_kw,
            "region_id": [0] * 3,
            "capacity_kw": [capacity_kw] * 3,
            "update_capacity": [True] * 3,
        }
    )


@pytest.mark.asyncio
async def test_rolling_capacity_raised_to_max_generation():
    """Generation above the rolling capacity raises it, and leaves the NedNL capacity alone."""
    mock_client = make_mock_client(STORED_ROLLING_CAPACITY_WATTS)
    data = make_nl_data([16_000_000, 17_000_000, 10_000_000], STORED_CAPACITY_WATTS / 1000)

    await save_generation_to_data_platform(data, mock_client, config_name="nl")

    mock_client.batch_update_location_capacity.assert_called_once()
    request = mock_client.batch_update_location_capacity.call_args.args[0]
    update = request.updates[0]

    assert update.new_effective_capacity_watts is None
    metadata = update.new_metadata.fields
    assert metadata["rolling_capacity_watts"].number_value == 17_000_000_000
    # the other metadata is kept, as the update replaces it
    assert metadata["country"].string_value == "nl"
    assert metadata["region_id"].number_value == 0
    # dated from the first generation above the old rolling capacity
    assert request.valid_from_utc == TIMESTAMPS[0]


@pytest.mark.asyncio
async def test_rolling_capacity_not_lowered():
    """Generation below the rolling capacity leaves it alone."""
    mock_client = make_mock_client(STORED_ROLLING_CAPACITY_WATTS)
    data = make_nl_data([10_000_000, 12_000_000, 9_000_000], STORED_CAPACITY_WATTS / 1000)

    await save_generation_to_data_platform(data, mock_client, config_name="nl")

    mock_client.batch_update_location_capacity.assert_not_called()


@pytest.mark.asyncio
async def test_rolling_capacity_missing_from_metadata():
    """Locations without a rolling capacity in their metadata are not updated."""
    mock_client = make_mock_client(rolling_capacity_watts=None)
    data = make_nl_data([16_000_000, 17_000_000, 10_000_000], STORED_CAPACITY_WATTS / 1000)

    await save_generation_to_data_platform(data, mock_client, config_name="nl")

    mock_client.batch_update_location_capacity.assert_not_called()


@pytest.mark.asyncio
async def test_rolling_capacity_merged_with_capacity_update():
    """A NedNL capacity change at the same time goes in the same update as the rolling capacity."""
    mock_client = make_mock_client(STORED_ROLLING_CAPACITY_WATTS)
    # the NedNL capacity changes, and only the latest generation is above the rolling capacity
    new_capacity_kw = 21_000_000
    data = make_nl_data([10_000_000, 12_000_000, 16_000_000], new_capacity_kw)

    await save_generation_to_data_platform(data, mock_client, config_name="nl")

    mock_client.batch_update_location_capacity.assert_called_once()
    request = mock_client.batch_update_location_capacity.call_args.args[0]
    assert len(request.updates) == 1
    update = request.updates[0]
    assert update.new_effective_capacity_watts == new_capacity_kw * 1000
    assert update.new_metadata.fields["rolling_capacity_watts"].number_value == 16_000_000_000


@pytest.mark.asyncio
async def test_rolling_capacity_not_updated_for_nl_no_curtailment():
    """The NedNL no curtailment save doesn't touch the rolling capacity."""
    mock_client = make_mock_client(STORED_ROLLING_CAPACITY_WATTS)
    data = make_nl_data([16_000_000, 17_000_000, 10_000_000], STORED_CAPACITY_WATTS / 1000)

    await save_generation_to_data_platform(data, mock_client, config_name="nl_no_curtailment")

    mock_client.batch_update_location_capacity.assert_not_called()


@pytest.mark.asyncio
async def test_rolling_capacity_sent_apart_from_capacity_updates():
    """Rolling only updates are in their own batch, so a rejected one can't drop capacity updates."""
    mock_client = make_mock_client(STORED_ROLLING_CAPACITY_WATTS)
    # the rolling capacity goes up at the first time, the capacity update is at the latest time
    new_capacity_kw = 21_000_000
    data = make_nl_data([16_000_000, 17_000_000, 10_000_000], new_capacity_kw)

    await save_generation_to_data_platform(data, mock_client, config_name="nl")

    assert mock_client.batch_update_location_capacity.call_count == 2
    capacity_request, rolling_request = [
        c.args[0] for c in mock_client.batch_update_location_capacity.call_args_list
    ]
    assert capacity_request.updates[0].new_effective_capacity_watts == new_capacity_kw * 1000
    assert capacity_request.updates[0].new_metadata is None
    assert rolling_request.updates[0].new_effective_capacity_watts is None
    rolling = rolling_request.updates[0].new_metadata.fields["rolling_capacity_watts"]
    assert rolling.number_value == 17_000_000_000
