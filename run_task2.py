import dask.dataframe as dd
import pandas as pd
from datetime import datetime, timedelta
import pytz
import os

DATA_PATH = "data/*.parquet"
OUTPUT_DIR = "task2_outputs"
os.makedirs(OUTPUT_DIR, exist_ok=True)

UK_TZ = pytz.timezone("Europe/London")


# ------------------------------------------------------------
# LOAD DATA
# ------------------------------------------------------------
def load_dataset():
    df = dd.read_parquet(DATA_PATH)
    df["timestamp"] = dd.to_datetime(df["epoch_ns"], unit="ns", utc=True)
    df["timestamp"] = df["timestamp"].dt.tz_convert("Europe/London")
    df["sensor_index"] = df["sensor_id"].str.replace("field_", "").astype(int)
    df["product_index"] = df["product_id"].str.replace("id_", "").astype(int)
    return df


# ------------------------------------------------------------
# FILTER FIRST 5 DAYS
# ------------------------------------------------------------
def filter_first_5_days(df):
    start = UK_TZ.localize(datetime(2020, 1, 1))
    end   = UK_TZ.localize(datetime(2020, 1, 6))
    return df[(df["timestamp"] >= start) & (df["timestamp"] < end)]


# ------------------------------------------------------------
# CREATE SNAPSHOT AT TIME t
# ------------------------------------------------------------

def create_snapshot(full_df, sim_time):
    sub = full_df[full_df["timestamp"] <= sim_time]

    if len(sub) == 0:
        return pd.DataFrame()

    sub = sub.sort_values("timestamp").groupby("sensor_index").tail(1)

    # ADD HUMAN READABLE COLUMN
    sub = sub.copy()
    sub["human_time"] = sub["timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")

    sub = sub.drop(columns=["epoch_ns"])

    return sub


# ------------------------------------------------------------
# MAIN SIMULATION
# ------------------------------------------------------------
def run_simulation():
    print("Loading dataset…")
    df = load_dataset()

    print("Filtering first 5 days…")
    df = filter_first_5_days(df)

    # Convert to pandas (only once)
    df = df.compute()

    print(f"Total rows in simulation dataset: {len(df)}")

    sim_start = UK_TZ.localize(datetime(2020, 1, 1, 0, 0, 0))
    sim_end   = UK_TZ.localize(datetime(2020, 1, 6, 0, 0, 0))
    step = timedelta(seconds=30)

    sim_time = sim_start

    print("Simulation running…")

    while sim_time < sim_end:

        snapshot = create_snapshot(df, sim_time)

        if not snapshot.empty:
            fname = sim_time.strftime("snapshot_%Y-%m-%dT%H-%M-%S.csv")
            full_path = os.path.join(OUTPUT_DIR, fname)
            snapshot.to_csv(full_path, index=False)
            print(f"Snapshot saved: {fname}")

        sim_time += step

    print("\n✓ Task 2 complete.")
    print(f"Snapshots stored in: {OUTPUT_DIR}/")


if __name__ == "__main__":
    run_simulation()
