# E-Commerce Sales ETL Pipeline

An end-to-end data pipeline that extracts raw e-commerce sales data, validates and cleans it, enriches it with business metrics, and saves an analysis-ready dataset. It is orchestrated with **Apache Airflow** to run daily and runs in **Docker**.

![Python](https://img.shields.io/badge/Python-3.13-blue)
![Pandas](https://img.shields.io/badge/Pandas-ETL-150458)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-Orchestration-017CEE)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED)

---

## Overview

| | |
|---|---|
| **Input** | `data/ecommerce_sales.csv`: 5,200 raw sales records, 9 columns |
| **Output** | `output/cleaned_sales_<timestamp>.csv`: 4,743 cleaned and enriched rows |
| **Schedule** | Daily at 00:00 UTC (`@daily`) |
| **Runtime** | ~0.2 seconds per run |

## Architecture

```
                    ┌──────────────── Airflow DAG: ecommerce_pipeline ────────────────┐
                    │                                                                  │
 ecommerce_sales.csv│   check_data  ──►  run_etl  ──►  final_report                    │
                    │                       │                                          │
                    └───────────────────────┼──────────────────────────────────────────┘
                                            ▼
        Extract ──► Validate ──► Clean ──► Enrich ──► Summarize ──► Load
        (CSV)       (schema,     (dedupe,   (total_price,  (revenue    (timestamped
                    nulls,       nulls,     order_month,   by product, CSV in
                    duplicates)  invalid    revenue_tier)  region,     output/)
                                 values)                   status)
```

### Pipeline steps

1. **Extract**: Loads the CSV with Pandas. Wrapped in a retry decorator with exponential backoff for temporary failures.
2. **Validate**: Checks that the required columns (defined in `config.yaml`) exist, and logs null counts, duplicate counts and data types.
3. **Clean**:
   - removes exact duplicates
   - drops rows missing `order_id` or `product`
   - filters out invalid quantities and prices (thresholds in config)
   - standardizes text to Title Case
   - fills remaining nulls with defaults
4. **Enrich**: Adds `total_price` (quantity × unit price), `order_month` and `revenue_tier` (Small / Medium / Large / Enterprise).
5. **Summarize**: Logs total revenue, average order value, top 5 products, revenue by region and order status breakdown.
6. **Load**: Writes a timestamped CSV to `output/`.

### Airflow DAG

| Task | Purpose |
|---|---|
| `check_data` | Confirms the source file exists before processing starts |
| `run_etl` | Runs the full extract → load pipeline |
| `final_report` | Logs a run summary |

Each task retries up to 2 times, with a 2-minute delay between attempts.

---

## Results (sample run)

| Stage | Rows |
|---|---|
| Raw records loaded | 5,200 |
| Duplicates removed | −200 |
| Missing `order_id` / `product` removed | −80 |
| Invalid quantity / price removed | −177 |
| **Clean records saved** | **4,743** |

**Business summary**
- Total revenue: **$6,289,607.57**
- Average order value: **$1,326.08**
- Top product by revenue: **Laptop** ($855,932.92)
- Top region by revenue: **South** ($1,578,048.94)

---

## Project structure

```
Ecommerce_ETL/
├── dags/
│   └── ecommerce_pipeline_dag.py   # Airflow DAG (3 tasks, daily schedule)
├── pipeline/
│   ├── ecommerce_pipeline.py       # ETL logic: extract, validate, clean, enrich, summarize, load
│   └── config.yaml                 # Paths, logging and cleaning rules
├── data/
│   └── ecommerce_sales.csv         # Source data
├── Dockerfile                      # Image for running the pipeline on its own
├── docker-compose.yaml             # Airflow services
├── requirements.txt
├── .env.example
└── README.md
```

`logs/` and `output/` are created automatically when the pipeline runs and are not tracked in git.

---

## Getting started

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- Git

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/Ecommerce_ETL.git
```
```bash
cd Ecommerce_ETL
```

### 2. Create the environment file

Linux / macOS:
```bash
cp .env.example .env
```
Windows (PowerShell):
```bash
copy .env.example .env
```
On Linux, set `AIRFLOW_UID` in `.env` to the output of `id -u`.

### 3a. Run with Airflow (scheduled)

```bash
docker compose up -d
```

Open http://localhost:8080 and log in with the credentials set in `docker-compose.yaml`. Switch on the `ecommerce_pipeline` DAG and trigger it with ▶. Cleaned files appear in `output/`.

To stop Airflow:
```bash
docker compose down
```

### 3b. Run the pipeline on its own (without Airflow)

```bash
docker build -t ecommerce-pipeline .
```

Linux / macOS / PowerShell:
```bash
docker run --rm -v "${PWD}/data:/app/pipeline/data" -v "${PWD}/output:/app/pipeline/output" -v "${PWD}/logs:/app/pipeline/logs" ecommerce-pipeline
```

---

## Configuration

All settings live in `pipeline/config.yaml`, so you can change behaviour without editing code:

```yaml
data:
  input_dir: "data"
  input_file: "ecommerce_sales.csv"
  output_dir: "output"

logging:
  level: "INFO"
  log_dir: "logs"
  log_file: "pipeline.log"

cleaning:
  min_quantity: 1
  min_price: 0.01
  required_columns:
    - order_id
    - product
    - quantity
    - unit_price
```

---

## Engineering features

- **Config-driven**: paths, thresholds and validation rules are in YAML, not hard-coded.
- **Fail fast on bad data**: the pipeline stops with a clear error if required columns are missing.
- **Retry with exponential backoff**: a reusable decorator handles temporary failures.
- **Structured logging**: timestamped logs go to both the console and `logs/pipeline.log`.
- **Error handling per stage**: each step logs failures with context before re-raising.
- **Containerized**: runs the same way on any machine with Docker.

## Challenges & lessons learned

- **Validation was silently skipped.** An inverted file-existence check in `load_config` returned an empty config whenever the file existed, so the pipeline "succeeded" without applying any rules. Fixing it exposed a real mismatch between the configured column names and the dataset. Lesson: test that your safety checks actually run.
- **File paths inside containers.** Paths that work locally don't exist inside a container. I solved this with volume mounts for `data/`, `output/` and `logs/`, which also keeps the results on the host machine.
- **Choosing what to retry.** Retrying a missing file wastes time. Retries are for temporary failures, not permanent ones.

## Future improvements

- [ ] Load cleaned data into PostgreSQL instead of CSV
- [ ] Add unit tests with `pytest`
- [ ] Add data quality checks with Great Expectations
- [ ] Process incremental (daily) data instead of the full file
- [ ] Build a dashboard on top of the output

---

## Author

**Seth Asante Kwarteng**, MSc Big Data student, JUNIA ISEN
[LinkedIn](https://linkedin.com/in/sethasantekwarteng)
