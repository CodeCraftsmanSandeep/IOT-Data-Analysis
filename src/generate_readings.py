"""Generator for large-scale synthetic sensor readings dataset using Dask."""
from datetime import datetime, timedelta

import dask.dataframe as dd
import dask.array as da
import dask
import numpy as np
import pandas as pd

def calculate_total_hours(
        year: int
    ) -> int:
    """
    Calculates the total number of hours in a given year robustly.

    @params year: The year for which to calculate total hours.

    @returns: Total number of hours in the specified year.
    """

    # Define the start of the year
    start_date = datetime(year, 1, 1)
    
    # Define the start of the next year (one day after the end of the target year)
    end_date = datetime(year + 1, 1, 1)
    # end_date = start_date + timedelta(days=10)
        
    # Calculate the time difference (timedelta object)
    time_difference: timedelta = end_date - start_date
    
    # Convert the total time difference to hours
    total_hours: int = int(time_difference.total_seconds() / 3600)
    
    return total_hours

def generate_single_sensor(
        sensor_id : str, 
        year : int, 
        readings_per_hour : int, 
        number_of_products: int
    ) -> pd.DataFrame:
    """
    Generate a single sensor's dataframe (pandas, for a Dask delayed task).

    @params sensor_id: The ID of the sensor.
    @params year: The year for which to generate readings.
    @params readings_per_hour: Number of readings to generate per hour.
    @params number_of_products: Number of different products.

    @returns: A pandas DataFrame with the generated readings.
    """
    
    # Time range
    start = np.datetime64(f"{year}-01-01")
    end   = np.datetime64(f"{year+1}-01-01")

    # start = np.datetime64(f"{year}-01-01")
    # end   = start + np.timedelta64(10, "D")

    total_hours = int((end - start) / np.timedelta64(1, "h"))
    n = total_hours * readings_per_hour

    # Random timestamps inside each hour (ns)
    base_ts = start.astype("datetime64[ns]").astype(np.int64)
    hour_offsets = np.arange(total_hours) * (3600 * 10**9)

    # Expand to include readings_per_hour inside each hour
    hour_offsets = np.repeat(hour_offsets, readings_per_hour)
    jitter = np.random.randint(0, 3600 * 10**9, size=n)

    timestamps_ns = base_ts + hour_offsets + jitter

    # Product IDs
    product_ids = np.random.randint(0, number_of_products, size=n)

    # Sensor numeric x
    x = int(sensor_id.split("_")[1])

    # Distribution mean and std
    means = (x / 10 - 1) + product_ids
    stds = np.log10(x + 1) + product_ids

    values = np.random.normal(loc=means, scale=stds)

    # Build pandas DataFrame
    df = pd.DataFrame({
        "epoch_ns": timestamps_ns,
        "product_id": [f"id_{p}" for p in product_ids],
        "sensor_id": sensor_id,
        "value": values
    })

    return df

def generate_readings(
    year: int,
    readings_per_hour_per_sensor: int,
    number_of_sensors: int,
    number_of_products: int,
    output_dir: str,
) -> int:
    """
    Efficient large-scale data generator using Dask.
    Generates multi-GB output without loading into memory.

    @params year: The year for which to generate readings.
    @params readings_per_hour_per_sensor: Number of readings per hour for each sensor.
    @params number_of_sensors: Number of different sensors.
    @params number_of_products: Number of different products.
    @params output_dir: The directory where the readings will be saved.

    @returns: The total number of readings generated.
    """

    # ---- Create sensors list ----
    sensors = [f"field_{i}" for i in range(number_of_sensors)]

    # ---- Build delayed tasks ----
    dfs = [
        dask.delayed(generate_single_sensor)(
            sensor_id=s,
            year=year,
            readings_per_hour=readings_per_hour_per_sensor,
            number_of_products=number_of_products,
        )
        for s in sensors
    ]

    # ---- Convert into Dask DataFrame ----
    ddf = dd.from_delayed(dfs)

    # ---- Write out (Parquet recommended) ----
    ddf.to_parquet(
        output_dir,
        write_index=False,
        engine="pyarrow",
    )

    total_hours = calculate_total_hours(year)
    total = total_hours * readings_per_hour_per_sensor * number_of_sensors

    return total

__all__ = [
    "generate_readings",
]
