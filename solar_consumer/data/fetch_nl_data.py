"""Get Ned NL forecast and generation"""

import os
import time
from datetime import UTC, datetime, timedelta

import dotenv
import numpy as np
import pandas as pd
import requests
from entsoe import EntsoePandasClient
from entsoe.exceptions import NoMatchingDataError
from loguru import logger
from tqdm import tqdm

from solar_consumer.constants import NL_BASE_URL

# load .env variables
dotenv.load_dotenv()

# API base URL
BASE_URL = NL_BASE_URL

# Get API credentials from environment variables
API_KEY = os.getenv("APIKEY_NEDNL")

# Create session with default headers
session = requests.Session()
session.headers.update({"X-AUTH-TOKEN": API_KEY, "Accept": "application/ld+json"})


def fetch_with_retry(
    session, url, params, max_retries=3, initial_delay=5
):  # increased initial delay to 5 seconds
    for attempt in range(max_retries):
        try:
            response = session.get(url, params=params, allow_redirects=False)

            if response.status_code == 200:
                # Add consistent delay after successful request
                time.sleep(0.1)  # ~180 requests per 5 minutes
                return response.json()

            if response.status_code == 429:
                wait_time = initial_delay * (2**attempt)  # exponential backoff
                logger.warning(f"Rate limit hit. Waiting {wait_time} seconds...")
                time.sleep(wait_time)
                continue

            logger.error(f"Error: Status code {response.status_code}")
            logger.info("Response:", response.json())
            return None

        # any failure of the request is logged and treated as "no data"
        except Exception as e:  # noqa: BLE001
            logger.error(f"Request failed: {e!s}")
            return None

    logger.warning("Max retries reached")
    return None


def fetch_nl_data(historic_or_forecast: str = "generation"):
    """
    Save fetched API data to a CSV file

    Parameters:
        historic_or_forecast (str): Type of data to fetch. Default is "generation".
    """

    logger.info(f"Fetching data from the Ned NL API for {historic_or_forecast} data.")

    # Initialize empty DataFrame to store all results
    all_data = pd.DataFrame()
    now = datetime.now(tz=UTC)  # Use UTC timezone

    # Define date range
    if historic_or_forecast == "generation":
        end_date = now.replace(hour=0) + timedelta(days=1)  # to ~ midnight tonight
        start_date = end_date - timedelta(days=2)
    else:
        # For forecast data, set start_date to 2 hours in the past from the current time
        end_date = now + timedelta(days=7)
        start_date = now - timedelta(hours=2)

    logger.debug(f"Fetching data from {start_date} to {end_date} for {historic_or_forecast} data.")

    current_date = start_date

    # Calculate total number of days for progress bar
    total_days = (end_date - start_date).days

    # Create progress bar
    for _ in tqdm(range(total_days), desc="Processing dates"):
        # Calculate next day
        next_date = current_date + timedelta(days=1)

        # Use existing session and BASE_URL from above
        url = f"{BASE_URL}/utilizations"

        # should be 2 for generation, 3 for forecast
        classification = 2 if historic_or_forecast == "generation" else 1

        # if forecast, only get national, if generation get all sub regions
        n_points = 13 if historic_or_forecast == "generation" else 1

        for point in range(n_points):
            logger.debug(f"Fetching data for point {point} on {current_date.date()}")
            params = {
                "point": point,
                "type": 2,  # solar
                "granularity": 4,
                "granularitytimezone": 0,
                "classification": classification,
                "activity": 1,
                "validfrom[strictly_before]": next_date.strftime("%Y-%m-%d"),
                "validfrom[after]": current_date.strftime("%Y-%m-%d"),
            }

            data = fetch_with_retry(session, url, params)

            # Extract utilization data into a DataFrame
            utilizations = data["hydra:member"]

            if utilizations:
                # Create DataFrame for current day
                df = pd.DataFrame(
                    [
                        {
                            "id": util["id"],
                            "point": util["point"],
                            "type": util["type"],
                            "granularity": util["granularity"],
                            "activity": util["activity"],
                            "classification": util["classification"],
                            "capacity (kW)": util["capacity"],
                            "volume (kWh)": util["volume"],
                            "percentage": util["percentage"],
                            "validfrom (UTC)": datetime.fromisoformat(util["validfrom"]),
                            "validto (UTC)": datetime.fromisoformat(util["validto"]),
                            "lastupdate (UTC)": datetime.fromisoformat(util["lastupdate"]),
                            "region_id": point,
                        }
                        for util in utilizations
                    ]
                )
                # log the update time
                logger.info(
                    f"Data fetched up to {df['validfrom (UTC)'].max()} "
                    f"with last update at {df['lastupdate (UTC)'].max()}"
                )

                if historic_or_forecast == "generation":
                    # remove any data less than update time.
                    # In the past we have had some spiky generation data
                    # https://github.com/openclimatefix/solar-consumer/issues/168
                    # https://github.com/openclimatefix/solar-consumer/issues/237
                    df["validto (UTC)"] = pd.to_datetime(df["validto (UTC)"])
                    df = df[df["validto (UTC)"] < 
                            df["lastupdate (UTC)"].max() - pd.Timedelta(minutes=15)]
                    
                    logger.info(
                        f"After trimming, data fetched up to {df['validfrom (UTC)'].max()} "
                        f"with last update at {df['lastupdate (UTC)'].max()}"
                    )

                # Append to main DataFrame
                all_data = pd.concat([all_data, df], ignore_index=True)

        current_date = next_date

    all_data["validfrom (UTC)"] = pd.to_datetime(all_data["validfrom (UTC)"])

    # Sort final DataFrame by timestamp
    all_data = all_data.sort_values("validfrom (UTC)")

    # get the total site capacity and
    # set very small percentages update_capacity=False
    all_data["update_capacity"] = True
    all_data["capacity_kw"] = all_data["capacity (kW)"] / all_data["percentage"]
    small_percentage = all_data["percentage"] < 0.01
    # flag that we should not update capacity and
    # set capacity_kw to a default value (we need it to be something, not nan,
    # otherwise generation values dont get saved)
    all_data.loc[small_percentage, "update_capacity"] = False

    # change region_id to integer, just to be safe
    all_data["region_id"] = all_data["region_id"].astype(int)

    # Drop unnecessary columns
    all_data = all_data.drop(
        columns=[
            "id",
            "point",
            "type",
            "granularity",
            "activity",
            "classification",
            "percentage",
        ]
    )  # , 'emission', 'emissionfactor'])

    logger.info(f"Final DataFrame shape: {all_data.shape}")
    # rename columns to match the schema
    all_data["solar_generation_kw"] = all_data["capacity (kW)"]
    all_data.rename(
        columns={
            "validfrom (UTC)": "target_datetime_utc",
        },
        inplace=True,
    )

    # remove any future data
    if historic_or_forecast == "generation":
        # we pull a bit of future data, so update to only return historic values
        end_date = now - timedelta(minutes=15)

    all_data = all_data[all_data["target_datetime_utc"] <= end_date]
    all_data = all_data[all_data["target_datetime_utc"] >= start_date]

    # lets check that the regional capacities are close to the national one
    all_data = check_national_capacity_equals_regional_sum(all_data)

    # lets add the potential generation values
    if (
        historic_or_forecast == "generation"
        and os.getenv("NL_POTENTIAL_GENERATION", "False").lower() == "true"
    ):
        all_data = make_potential_generation(all_data)

    logger.debug(f"Fetched {len(all_data)} rows of {historic_or_forecast} data from the API.")
    logger.debug(
        f"Timestamps go from {all_data['target_datetime_utc'].min()} "
        f"to {all_data['target_datetime_utc'].max()}"
    )

    return all_data


def check_national_capacity_equals_regional_sum(data):
    """Check if regional solar capacities are equal to national capacity.

    We want to make sure that the regional capacites are equal to the national,
    if not, set all to nans and add warning

    Note we ingnore any timestamps if there are any nans already in the capacity
    """

    df = data.copy()[["target_datetime_utc", "region_id", "capacity_kw"]]
    df.set_index("target_datetime_utc", drop=True, inplace=True)

    # Drop any rows with nans as we won't be able to check them
    df = df.dropna()

    # lets only consider datetimes that have all the region ids from 0 to 12
    df = df.sort_values(["target_datetime_utc", "region_id"])
    df_datetime_grouped = df["region_id"].astype(str).groupby(["target_datetime_utc"]).sum()
    df_datetime_grouped_idx = df_datetime_grouped == "0123456789101112"
    if sum(df_datetime_grouped_idx) == 0:
        logger.warning("No datetimes have all region ids from 0 to 12. Cannot validate capacity")
        data["update_capacity"] = False
        return data
    else:
        idx = data["target_datetime_utc"].isin(df_datetime_grouped[df_datetime_grouped_idx].index)
        data.loc[~idx, "update_capacity"] = False

    # lets split the national and regional and sum up the regional
    national_capacities = df[df["region_id"] == 0]["capacity_kw"]
    regional_capacities = (
        df[df["region_id"] != 0].groupby("target_datetime_utc").sum()["capacity_kw"]
    )

    # compare per datetime, datetimes in only one of the two series are not compared
    national_capacities, regional_capacities = national_capacities.align(
        regional_capacities, join="inner"
    )

    # lets find the datetimes that are close enough
    update_idx = np.isclose(regional_capacities, national_capacities, atol=0, rtol=0.001)
    dont_update_capacity_datetimes = national_capacities.index[~update_idx]
    dont_update_capacity_idx = data["target_datetime_utc"].isin(dont_update_capacity_datetimes)

    if any(dont_update_capacity_idx):
        logger.warning(
            f"National capacity is not close to sum of regional capacities for {len(dont_update_capacity_datetimes)} datetimes. "
            "Setting 'update_capacity' to False for these datetimes."
            f" These date times are {dont_update_capacity_datetimes.tolist()}"
        )

    data.loc[dont_update_capacity_idx, "update_capacity"] = False

    return data


def get_entsoe_day_prices(start: pd.Timestamp, end: pd.Timestamp, api_key: str) -> pd.DataFrame:
    """Fetch the day-ahead prices from the ENTSOE API.

    We need to a ENSTOE api_key
    """

    client = EntsoePandasClient(api_key=api_key)
    country_code = "NL"  # Netherlands

    # methods that return Pandas Series
    logger.debug(
        f"Fetching day-ahead prices from ENTSOE API for {country_code} from {start} to {end}"
    )
    # Retry transient failures when fetching ENTSOE day-ahead prices.
    max_retries = 3

    for attempt in range(max_retries):
        try:
            data = client.query_day_ahead_prices(
                country_code,
                start=start,
                end=end,
            )
            break

        except NoMatchingDataError as e:
            logger.warning(f"No matching data found for ENTSOE API request: {e}")

            if attempt == max_retries - 1:
                logger.warning("Failed to fetch ENTSOE day-ahead prices after all retries. " \
                "Using empty DataFrame.")
                data = pd.DataFrame(columns=["NL_day_ahead_prices_euros_per_mwh", 
                                             "target_datetime_utc"])
                data.index.name = "target_datetime_utc"

        except Exception as e:  # noqa: BLE001 - prices are optional, generation must still save
            logger.warning(f"Attempt {attempt + 1}/{max_retries} failed: {e}")

            if attempt == max_retries - 1:
                # ENTSOE being down should not stop us saving generation data.
                # Carry on with no prices, so no curtailment adjustment is made.
                logger.exception(
                    "Failed to fetch ENTSOE day-ahead prices after all retries. "
                    "Carrying on without prices, no curtailment adjustment will be made."
                )
                data = pd.DataFrame(
                    columns=["NL_day_ahead_prices_euros_per_mwh", "target_datetime_utc"]
                )
                data.index.name = "target_datetime_utc"
                break

            time.sleep(2**attempt)

    # validate data
    if data.empty:
        logger.warning("No data returned from ENTSOE API.")
        return pd.DataFrame(columns=
            ["NL_day_ahead_prices_euros_per_mwh", "target_datetime_utc"])

    # check there are not nans
    if data.isnull().values.any():
        logger.warning("Data contains NaNs.")
        return pd.DataFrame()

    # make sure timezone is utc
    data.index = data.index.tz_convert("UTC")

    # convert to dataframe with columns ['target_datetime_utc', 'price']
    data = data.reset_index()
    data.columns = ["target_datetime_utc", "NL_day_ahead_prices_euros_per_mwh"]
    data["target_datetime_utc"] = pd.to_datetime(data["target_datetime_utc"])

    return data


def make_potential_generation(data: pd.DataFrame) -> pd.DataFrame:
    """Create a DataFrame for potential solar generation.

    params:
    - data: A DataFrame containing the relevant input data. This needs to have the columns solar_generation_kw
    """

    logger.debug("Creating potential solar generation .")

    col = "solar_generation_no_curtailment_kw"
    data[col] = data["solar_generation_kw"]

    start = pd.Timestamp(data["target_datetime_utc"].min())
    end = pd.Timestamp(data["target_datetime_utc"].max())

    # get prices for that day
    api_key = os.getenv("APIKEY_ENTSOE")
    prices = get_entsoe_day_prices(start=start, end=end, api_key=api_key)
    data = data.merge(prices, on="target_datetime_utc", how="left")

    # curtailment modelling.
    # 2026-05-13
    # When there are negative prices, NEDNL model the reduction in generation values
    # to get back the potential generation, we multiply by 1.11.
    price_threshold = 0
    multiplier = 1.11
    negative_price_idx = data["NL_day_ahead_prices_euros_per_mwh"] <= price_threshold
    data[col] = data[col].mask(negative_price_idx, data[col] * multiplier)

    return data
