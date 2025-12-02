# IoT monitoring platform
---

## 🚀 Setup Instructions

### **1. Make the setup script executable**

Inside your repo folder:

```bash
chmod +x setup.sh
```

### **2. Run the setup script**

This will create a virtual environment, activate it, and install all dependencies:

```bash
./setup.sh
```

---

## 🧪 Using the Virtual Environment

### **Activate the virtual environment**

Mac / Linux:

```bash
source venv/bin/activate
```

After activation, your terminal will show:

```
(venv) your-terminal $
```

---

### **Deactivate the virtual environment**

Simply run:

```bash
deactivate
```

Your terminal will return to normal without the `(venv)` prefix.

---


## Assumptions and Implementation Choices

### `run_generation`

* Input formats like `.csv` or `.txt` **can** be used, but they are not optimal for this project. These formats consume a large amount of disk space and are inefficient for reading and writing.
* The project stores data in **Parquet** format, which is highly efficient with **Dask**. Parquet provides excellent compression and fast read/write performance, making it the preferred choice.

#### Running the generator

```bash
python3 run_generation.py
```

* Generated data will be saved in the `data` directory.

---

### `run_task1`


```bash
python3 run_task1.py
```

* Sensor IDs `[10, 100, 1000]` are not multiples of 3. During sensor filtering, only sensors that are multiples of 3 are kept. For example, sensors `[3, 30, 3000]` are used instead.
* During aggregation, if a group contains only a single data point, the **standard deviation** cannot be calculated and will be empty in the results.
* Outputs will be written into task1_outputs

---

### `run_task2`

```bash
python3 run_task2.py
```
* Outputs will be written into task2_output



---