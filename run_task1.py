import matplotlib.pyplot as plt
import dask.dataframe as dd
import pandas as pd
import numpy as np
import holidays
import pytz
import os
from datetime import datetime, timedelta

# --------------------------------------------------------
# CONFIG
# --------------------------------------------------------
DATA_PATH = "data/*.parquet"
UK_TZ = pytz.timezone("Europe/London")
YEAR = 2020
SENSOR_IDS_TO_PLOT = [3, 30, 300]

OUTPUT_DIR = "task1_outputs"
os.makedirs(OUTPUT_DIR, exist_ok=True)


# --------------------------------------------------------
# LOAD DATA
# --------------------------------------------------------
def load_dataset():
    df = dd.read_parquet(DATA_PATH)

    # Convert epoch ns → datetime (lazy)
    df["timestamp"] = dd.to_datetime(df["epoch_ns"], unit="ns", utc=True)
    df["timestamp"] = df["timestamp"].dt.tz_convert("Europe/London")

    # Numeric index extraction
    df["sensor_index"] = df["sensor_id"].str.replace("field_", "").astype(int)
    df["product_index"] = df["product_id"].str.replace("id_", "").astype(int)

    return df


# --------------------------------------------------------
# GET NON-HOLIDAY MONDAYS
# --------------------------------------------------------
def get_non_holiday_mondays():
    uk_holidays = holidays.UK(years=[YEAR])
    mondays = []

    date = datetime(YEAR, 1, 1)
    while date.year == YEAR:
        if date.weekday() == 0 and date not in uk_holidays:
            mondays.append(date)
        date += timedelta(days=1)

    return mondays


# --------------------------------------------------------
# FILTER BY TIME WINDOW
# --------------------------------------------------------
def filter_to_window(df, mondays):
    filtered_parts = []

    for m in mondays:
        start = UK_TZ.localize(datetime(m.year, m.month, m.day, 9, 30))
        end   = UK_TZ.localize(datetime(m.year, m.month, m.day, 12, 30))

        part = df[(df["timestamp"] >= start) & (df["timestamp"] < end)]
        part = part.assign(monday_date=m.date())

        filtered_parts.append(part)

    return dd.concat(filtered_parts, ignore_index=True)


# --------------------------------------------------------
# SENSOR FILTER (x % 3 == 0)
# --------------------------------------------------------
def filter_sensors(df):
    return df[df["sensor_index"] % 3 == 0]


# --------------------------------------------------------
# AGGREGATION — PER DAY
# --------------------------------------------------------
def aggregate_per_day(df):
    df = df.assign(window_start=df["timestamp"].dt.floor("10min"))
    out = (
        df.groupby(["monday_date", "window_start", "sensor_index"])
          .agg(mean_value=("value", "mean"), std_value=("value", "std"))
          .reset_index()
          .compute()
    )
    out = out.assign(sensor=out["sensor_index"].astype(str).map(lambda x: f"field_{x}"))
    out = out.drop(columns=["sensor_index"])
    out = out.sort_values(by=["sensor", "monday_date", "window_start"])

    # Save per-day CSVs
    for monday, sub in out.groupby("monday_date"):
        sub.to_csv(f"{OUTPUT_DIR}/per_day_{monday}.csv", index=False)

    return out


# --------------------------------------------------------
# AGGREGATION — ALL DAYS COMBINED
# --------------------------------------------------------
def aggregate_across_all_days(df):
    df = df.assign(window_start=df["timestamp"].dt.floor("10min"))
    out = (
        df.groupby(["window_start", "sensor_index"])
          .agg(mean_value=("value", "mean"), std_value=("value", "std"))
          .reset_index()
          .compute()
    )

    out = out.assign(sensor=out["sensor_index"].astype(str).map(lambda x: f"field_{x}"))
    out = out.drop(columns=["sensor_index"])
    out = out.sort_values(
        by=["sensor", "window_start"]
    )

    out.to_csv(f"{OUTPUT_DIR}/across_all_days.csv", index=False)

    return out


# --------------------------------------------------------
# GRAPHICS
# --------------------------------------------------------
def generate_graphics(df):
    """
        Create bar plots: x-axis = product_id, y-axis = average value across all days, 
        one plot per sensor in SENSOR_IDS_TO_PLOT.
        Uses Dask to avoid computing the entire dataset at once.
    """
    for sid in SENSOR_IDS_TO_PLOT:
        # Filter for this sensor
        sub = df[df["sensor_index"] == sid]

        # Aggregate by product_index using Dask
        agg = sub.groupby("product_index")["value"].mean().reset_index().compute()

        if agg.empty:
            print(f"Warning: No data for sensor {sid}, skipping plot.")
            continue
        
        agg = agg.sort_values("product_index")
        plt.figure(figsize=(10, 6))
        plt.bar(agg["product_index"].astype(str), agg["value"], color="skyblue")
        plt.title(f"Average Value Across All Days — Sensor {sid}")
        plt.xlabel("Product ID")
        plt.ylabel("Average Value")
        plt.xticks(rotation=45)
        plt.tight_layout()

        plt.savefig(f"{OUTPUT_DIR}/avg_value_sensor_{sid}.png")
        plt.close()

        print(f"Plot saved for sensor {sid}")


# --------------------------------------------------------
# MAIN
# --------------------------------------------------------
def main():
    print("Loading dataset…")
    df = load_dataset()

    mondays = get_non_holiday_mondays()
    print(f"Found {len(mondays)} valid Mondays.")
    print("Filtering time window…")

    df = filter_to_window(df, mondays)
    df = filter_sensors(df)

    print("Computing per-day aggregations…")
    aggregate_per_day(df)

    print("Computing across-all-days aggregation…")
    aggregate_across_all_days(df)

    print("Generating graphics…")
    generate_graphics(df)

    print("\n✓ Task 1 complete.")
    print(f"All results saved to: {OUTPUT_DIR}/")


if __name__ == "__main__":
    main()
