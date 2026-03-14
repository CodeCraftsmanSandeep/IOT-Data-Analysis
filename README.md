# 📡 IoT Monitoring Platform — Data Generation, Batch Analytics & Streaming Simulation using Python (Dask, Pandas, Numpy, Data structures)
(This is a core Python based project for data-generation of very large size (60+GB) and performing analysis on large data that does not fit in memory)

This repository implements the core components of an IoT monitoring platform using Python packages, capable of:

* Generating **60GB+ historical sensor data**
* Running large-scale **batch analytics** across all Mondays of 2020
* Simulating a **real-time data stream** with snapshot creation
* Handling large datasets efficiently using **Dask + Parquet**

The solution is designed to run on a **standard machine (≤16GB RAM)** while processing massive time-series datasets.

---

# 🚀 Setup Instructions

### **1. Make the setup script executable**

```bash
chmod +x setup.sh
```

### **2. Run the setup script**

Creates a virtual environment and installs all dependencies:

```bash
./setup.sh
```

---

# 🧪 Using the Virtual Environment

### **Activate**

```bash
source venv/bin/activate
```

### **Deactivate**

```bash
deactivate
```

---

# 🛠 Project Structure

```
Client-Jerin/
│── src/                    # Core library code
│── run_generation.py       # Task 1A: 2020 data generation (60GB+)
│── run_task1.py            # Task 1B: Batch processing & plots
│── run_task2.py            # Task 2: Streaming simulation + snapshots
│── task1_outputs/          # Output tables + graphs
│── task2_outputs/          # Streaming snapshots
│── data/                   # Generated parquet data
│── requirements.txt
│── setup.sh
│── README.md
```

---

# 🎯 Task Descriptions

## **Task 1 — Historical Data Generation**

Run with:

```bash
python3 run_generation.py
```

* Generates sensor readings for **2001 sensors**
* For each reading:

  * Random timestamp across 2020
  * product_id ∈ {id_0 … id_10}
  * sensor_id = `field_{x}`
  * values follow:

    ```
    mean      = x/10 - 1 + product_id
    std_dev   = log10(x + 1) + product_id
    ```
* Stores output using **Parquet**, optimized for large-scale IO
* Input formats like `.csv` or `.txt` **can** be used, but they are not optimal for this project. These formats consume a large amount of disk space and are inefficient for reading and writing.
* The project stores data in **Parquet** format, which is highly efficient with **Dask**. Parquet provides excellent compression and fast read/write performance, making it the preferred choice.

Output directory:

```
data/
```

---

## **Task 1 — Batch Analysis**

Run with:

```bash
python3 run_task1.py
```

### Pipeline:

✔ Filter all **non-holiday Mondays** in 2020
✔ Convert timestamps to **UK timezone**
✔ Select time window **09:30–12:30**
✔ Keep only sensors where `index % 3 == 0`
✔ Aggregate in 10-minute windows
✔ Compute **mean and std.dev** per window
✔ Generate bar plots across all days

Notes:

* Sensor IDs `[10, 100, 1000]` are not multiples of 3. During sensor filtering, only sensors that are multiples of 3 are kept. For example, sensors `[3, 30, 3000]` are used instead.
* During aggregation, if a group contains only a single data point, the **standard deviation** cannot be calculated and will be empty in the results.
* Outputs will be written into task1_outputs

Outputs:

```
task1_outputs/
```

---

## **Task 2 — Real-Time Streaming Simulation**

Run with:

```bash
python3 run_task2.py
```

* Uses real timestamps from the first **5 days** of the dataset
* Replays them in simulated real time
* Every **30 seconds**, creates a **snapshot** of the latest values of the sensors

Output directory:

```
task2_outputs/
```

---

# 📦 Why These Technologies? (Design Choices)

Processing 60GB+ of time-series data is non-trivial.
This architecture allows the entire pipeline to run efficiently on a normal laptop.

---

## 🧠 Why Dask?

### ✔ Works with datasets larger than RAM

Only loads necessary chunks — essential for 60+ GB processing.

### ✔ Parallel processing across all CPU cores

Speeds up:

* time-window filtering
* groupbys
* aggregations
* parquet reads/writes

### ✔ Ideal for time-indexed computations

Filtering by day/hour/timezone is extremely efficient.

### ✔ Natural fit for Parquet format

Dask + PyArrow provide the best performance for columnar storage.

### ✔ Streaming simulation benefits from lazy evaluation

Only reads required chunks during replay.

---

## 📦 Why Each Package in `requirements.txt` Is Used

### **dask[distributed]**

Core engine for batch analytics, parallel computation, and out-of-core execution.

### **dask-expr**

Optimized groupby + filtering engine (faster than old Dask DataFrame engine).

### **pandas**

Small in-memory transformations, timezone handling, local validation.

### **numpy**

Used in:

* sensor value Gaussian sampling
* jump+decay simulation (Task 2)
* numeric operations

### **pyarrow**

Handles Parquet reading/writing efficiently — required for large datasets.

### **holidays**

Used to filter **UK public holidays** for Task 1 Monday selection.

### **matplotlib**

Required to generate the bar plots for selected sensors.

---

# 🧩 Design Strengths & Trade-Offs

### **Strengths**

* Processed 60GB+ dataset on a typical laptop
* Fully parallelized pipeline
* Tasks are cleanly separated (generation, analytics, streaming)
* Uses efficient Parquet layout
* Clear logging & reproducible results
* Scalable to new sensors or more data

### **Trade-offs**

* Full dataset re-scan for some operations due to time constraints
* Plots could be optimized (e.g., using seaborn for nicer visuals)
* Streaming simulation uses simple replay logic rather than event-based queuing
* No database or message queue used (Kafka, Redis, etc.)
  → acceptable for assignment scope

---

# 🚀 Future Improvements

If more time were available:

### **1. Move to a cluster-backed scheduler**

* Dask Kubernetes / Dask-YARN
* Speeds up heavy window aggregations

### **2. Adopt a lakehouse format**

* Delta Lake or Iceberg
* Faster incremental updates
* ACID guarantees for snapshots

### **3. Add monitoring dashboards**

* Grafana + Prometheus
* Real-time streaming visualizations

### **4. Replace Matplotlib with Seaborn or Altair**

For better distribution plots.

### **5. Use Kafka for real-time streaming**

Much more realistic replay & anomaly detection system.

---
