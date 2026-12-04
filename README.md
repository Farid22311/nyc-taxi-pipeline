# nyc-taxi-pipeline
![tests](https://github.com/Farid22311/nyc-taxi-pipeline/actions/workflows/tests.yml/badge.svg)

An end-to-end data pipeline on NYC TLC Yellow Taxi trip data (in progress), built to learn and demonstrate core data engineering tools.

## Data

NYC TLC Yellow Taxi trips, monthly Parquet files, free and public, the files are not stored in the repo.

## Architecture

```mermaid
flowchart LR
    TLC["TLC monthly Parquet files"]
    subgraph Airflow["Airflow: taxi_pipeline (monthly)"]
        W["wait_for_file (sensor)"] --> D["download_month"] --> V["validate_file"] --> T["transform_month (pandas)"] --> L["load_month (delete, then insert by source_month)"] --> DB["dbt_build (runs dbt build)"]
    end
    TLC --> W
    L --> PG[("Postgres: clean_yellow_trips")]
    PG --> Q["SQL queries q01 to q06"]
    Z["taxi_zone_lookup (dbt seed)"] --> DBT
    PG --> DBT["dbt: staging views + tests"]
    DB --> DBT
    DBT --> M["marts: trips per hour, daily revenue, zone revenue"]
    TLC --> S["PySpark jobs: clean, aggregate, benchmark"]
    S --> P["Parquet partitioned by pickup date"]
    P --> B["S3-compatible bucket (Docker)"] --> DD["DuckDB SQL"]
```

## Results

Airflow runs the `taxi_pipeline` DAG monthly. The graph shows the six tasks (the last one, `dbt_build`, runs `dbt build`), all green for one month:

![Airflow graph of taxi_pipeline, all tasks green](docs/images/airflow_graph.png)

The run history includes a deliberately failed run for the month `2099-01`, which does not exist. I used it to test the sensor timeout and the alert log:

![Airflow run history with the failed 2099-01 run](docs/images/airflow_runs.png)

The load deletes the month's rows and inserts the new ones in one transaction, so a rerun gives the same counts. The log line shows both numbers:

![load_month log line with deleted and inserted counts](docs/images/load_month_log.png)

The Spark aggregation writes one folder per pickup date. A query for Aug 19 to 21 reads 3 of 32 folders:

```
output/trips_by_date/
  pickup_date=2026-07-31
  pickup_date=2026-08-01
  pickup_date=2026-08-02
  ...
  pickup_date=2026-08-30
  pickup_date=2026-08-31
(32 folders)
```

Trips per hour in August 2026 (q01): the busiest hour is 18 (235,723 trips) and the quietest is 4 (31,023).

![Trips per hour, August 2026](docs/images/trips_per_hour.png)

Daily revenue in August 2026 (q05, reversals excluded). Aug 20 is a spike at $4,327,427.23. q06 shows it is mainly more trips (+30%), not higher fares.

![Daily revenue, August 2026](docs/images/daily_revenue.png)

The charts are made by `scripts/make_charts.py` from the q01 and q05 results.

The dbt models sit on top of `clean_yellow_trips`. The lineage graph from `dbt docs` shows the source, the two staging models, the three marts and the revenue test:

![dbt lineage graph](docs/images/dbt_lineage.png)

## Stack

* Docker / Compose: runs the services (Postgres, Spark, Airflow), so the setup works the same on any machine.
* Postgres: the database where the data is stored and queried with SQL.
* PySpark: processes large amounts of data, used to clean and aggregate the data.
* Airflow: schedules and runs the pipeline steps automatically.
* dbt (Postgres adapter): builds the analytics models on top of the clean table and tests them.
* S3-compatible object storage (MinIO-style, in Docker) and DuckDB: hold the Spark Parquet output in a bucket and query it with SQL.
* pytest and GitHub Actions: test the cleaning rules and run the tests on every push.

## Status

- Week 1 (done): Postgres running via Docker Compose; raw August 2026 file loaded into a staging table (3,336,716 rows)
- Week 2 (done): clean table designed and loaded (3,336,715 rows); six analytical queries (q01 to q06); loader runs in a Docker container
- Week 3 (done): PySpark in a container. The cleaning job matches the Postgres clean table, the aggregation job writes output partitioned by pickup date, and a benchmark and a 4 GB memory test compare Spark with pandas.
- Airflow (done): Airflow 3.3.0 on a custom image (pandas, pyarrow, psycopg) in Docker Compose (`airflow/`). The `taxi_pipeline` DAG downloads, validates, transforms (pandas) and loads (delete then insert by `source_month`) one month at a time, with retries (`retries=2`, `retry_delay=20s`), a sensor that waits for the month's file, and an alert log for failed tasks. It is scheduled monthly (`@monthly`) and was backfilled for 2026-05 to 2026-08; the load maps columns by name, so a month whose file lacks a column still loads. `retry_demo` shows a task failing once and succeeding on the retry. The last task, `dbt_build`, runs `dbt build` after the load, in a separate virtual environment inside the Airflow image (see dbt).
- Tests (done): the cleaning rules and file checks live in `airflow/dags/taxi_rules.py` and are covered by 14 pytest tests that run in GitHub Actions on every push (see Tests).
- dbt (done): `dbt/taxi_dbt` has a source, two staging views, three mart tables, a zone lookup seed and 13 data tests; `dbt build` passes (19 of 19). See dbt.
- Object storage (done): the Spark output is uploaded to an S3-compatible bucket and queried with DuckDB; the revenue total matches Postgres and dbt (see Object storage layer).

## Repo structure

```
docker/              docker-compose.yml (Postgres, loader, Spark), Dockerfile.loader, Dockerfile.spark
docker/docker-compose.minio.yml  S3-compatible object storage (MinIO-style) for the Spark output
airflow/             Airflow's own docker-compose.yaml (official file, example DAGs off)
airflow/Dockerfile   custom image: pandas, pyarrow, psycopg (versions in airflow/requirements.txt)
airflow/requirements-dbt.txt  pinned dbt versions installed in the Airflow image (own virtual environment)
airflow/dags/        DAGs: hello_dag, taxi_pipeline, retry_demo
airflow/dags/taxi_rules.py  cleaning rules and file checks used by taxi_pipeline (no Airflow code, so it is easy to test)
scripts/             load_data.py (Parquet -> staging table), make_charts.py (README charts)
scripts/upload_to_s3.py  uploads output/trips_by_date to the bucket
scripts/query_bucket.py  DuckDB SQL over the bucket
docs/images/         screenshots and charts used in this README
spark_jobs/          PySpark jobs: 00_hello, 01_clean, 02_aggregate, 03_benchmark, 04_memory_test
sql/                 create_staging, create_clean, alter_clean, alter_clean_source_month, load_clean
sql/checks/          one-off queries I used to investigate the data and decide the cleaning rules
sql/queries/         analytical queries q01 to q06
tests/               pytest tests for taxi_rules.py
pytest.ini           pytest settings
requirements-dev.txt test dependencies
.github/workflows/tests.yml  GitHub Actions: runs pytest on every push
dbt/taxi_dbt/        dbt project: models/staging, models/marts, seeds/taxi_zone_lookup.csv, tests/
dbt/profiles_airflow/  dbt profile used inside Airflow (reads the PROJECT_PG_* variables, no secrets)
requirements-dbt.txt pinned dbt versions
data/                local Parquet files (not committed)
data/downloads/      files downloaded by Airflow (not committed)
data/clean/          cleaned files written by the Airflow DAG (not committed)
output/              Spark output (not committed)
requirements.txt     Python dependencies for the loader
requirements-spark.txt  Python dependencies for the Spark image
```

## Data model

The data lands in two tables, so the raw file is never altered.

- `staging_yellow_trips`: the file exactly as loaded. 21 columns, no constraints.
- `clean_yellow_trips`: typed and constrained, with a surrogate `trip_id` and two flags: `has_passenger_count` and `is_reversal`.

Money columns are `NUMERIC(10,2)` in the clean table, not `DOUBLE PRECISION` as in staging. Floating point cannot represent most decimal amounts exactly, so sums of fares would drift. Distance stays `DOUBLE PRECISION` because it is a measurement, not money.

The clean load is idempotent. `load_clean.sql` truncates the table, restarts the identity and inserts in one transaction, so a rerun gives identical rows and identical `trip_id` values.

The clean table has a `source_month` column (the month of the file a row came from, for example `2026-08`). The Airflow DAG loads one month at a time: it deletes that month's rows and inserts the new ones in one transaction, so rerunning a month gives the same rows. The `trip_id` values of a reloaded month change, because the identity keeps counting. Rows are keyed by file month, not pickup month, so the 14 July pickups inside the August file stay with August and a rerun cannot duplicate them.

## Cleaning decisions

I checked the data before loading. All 3,336,716 rows fit the `NUMERIC(10,2)` range (largest value 5,530.74), and no column that is `NOT NULL` in the clean table contains a NULL. Result: 3,336,715 rows in the clean table.

| Finding | Rows | Decision | Reason |
|---|---|---|---|
| No passenger count | 921,181 | Keep, flag `has_passenger_count` | A different population: average distance 8.93 vs 3.37 miles, average fare $25.14 vs $19.65. Dropping them would hide that; the flag lets each query include or exclude them. |
| Negative amounts (reversals) | 14,510 | Keep, flag `is_reversal` | Negatives appear in almost every money column, and 72.8% of negative fares have payment type 4 or 3. The file does not show whether each reversal's original trip is present, so the flag lets each query choose. Rule: `fare_amount < 0 OR total_amount < 0`. |
| Pickup in 2009 | 1 | Drop | A plausible trip with an impossible date. The true date cannot be recovered, so it cannot be placed in any hourly or zone aggregate. |
| Pickup in July 2026 | 14 | Keep | Valid timestamps on plausible trips, reported in the next month's file. |
| Pickup after dropoff | 3 | Keep | The true order cannot be recovered, but pickup time and fare are still correct for trips per hour and revenue per zone. |
| Zero passengers | 7,478 | Keep | Ordinary trips, slightly smaller than average (2.51 vs 3.37 miles, $17.80 vs $19.66). Already identifiable by `passenger_count = 0`, so no extra flag. |

A flag names a rule once, so queries don't each rewrite it. `is_reversal` is the clear case: it combines two columns and is easy to get wrong. `has_passenger_count` is the weaker case: `passenger_count IS NOT NULL` gives the same result, but the flag marks a whole block of rows with different behaviour (see the table above). Conditions that one existing column already shows, such as zero passengers, get no flag.

## Analytical queries

All queries run on `clean_yellow_trips` and exclude reversals (`WHERE NOT is_reversal`): a reversal is a refund or voided charge, not a trip. Revenue is therefore gross, about 0.43% above net if the original charges are in the file. Because the table now holds several months, every query also filters on `source_month = '2026-08'`, so the results below are for the August 2026 file.

| Query | Question | Finding |
|---|---|---|
| q01 | Trips per hour | Busiest hour is 18 (235,723 trips), quietest is 4 (31,023). |
| q02 | Top zones by trips, with revenue per trip and average miles | Zones 132 (JFK) and 138 (LaGuardia) earn $77.50 and $68.50 per trip against $21.78 to $29.94 elsewhere. Their average miles are 14.40 and 9.48 against 2.24 to 4.27, so the premium comes from trip length. |
| q03 | Top zones per payment type (window function) | Zones 132 and 138 rank first or second for payment types 1 to 4. Payment type 0 is led by zone 79. |
| q04 | Running total of daily revenue (window function) | Ends at $100,779,468.23, which matches the non-reversal revenue total. |
| q05 | Day-over-day revenue change (`LAG`) | Jul 31 is a partial day, so the Aug 1 change is meaningless. Aug 20 is a spike ($4,327,427.23, +$1,249,617.47). Mondays are the lowest days. |
| q06 | Aug 19 to 21: trips, revenue, revenue per trip | Trips rose 30% on Aug 20 (104,685 to 136,144) and fell back on Aug 21 (100,481). Revenue per trip moved from $29.40 to $31.79 and stayed at $31.29, so the spike is mainly more trips. |

## Spark jobs

The same cleaning rules as the Postgres clean table, applied in PySpark. Spark runs in its own container, so no Java is needed on the host.

| Job | What it does | Check |
|---|---|---|
| `00_hello.py` | Reads the August file and prints schema and row count | 3,336,716 rows, same as staging |
| `01_clean.py` | Filters pickups before 2020-01-01, adds `has_passenger_count` and `is_reversal`, writes Parquet | 3,336,715 rows, 14,510 reversals, 921,181 without passenger count, revenue $100,779,468.23 |
| `02_aggregate.py` | Trips per hour and revenue per zone (reversals excluded, money as `DECIMAL`); writes output partitioned by `pickup_date` | Same numbers as q01 and q02; reading Aug 19 to 21 touches only 3 of 32 partition folders (`PartitionFilters` in `explain()`) |
| `03_benchmark.py` | Times Spark against pandas | See below |
| `04_memory_test.py` | Runs one tool on all 24 columns, for the memory-capped comparison | pandas killed at 4 GB, Spark finishes |

I partition by pickup date, not by timestamp (millions of tiny folders) and not by passenger count (921,181 nulls, one folder holds most trips, and no query filters on it).

## Spark vs pandas

Both tools compute trips and revenue per pickup zone, reversals excluded, over 5 monthly files (May to September): 18,597,780 trips, 3 of 24 columns read, same container, 3 runs each. Both return identical results (18,597,780 trips, $574,906,761.04).

| Tool | Run 1 | Run 2 | Run 3 | Median |
|---|---|---|---|---|
| pandas | 2.6s | 12.0s | 2.3s | 2.6s |
| Spark | 11.5s | 1.0s | 1.0s | 1.0s |

Warm, Spark was about 2.5x faster (1.0s against 2.6s median). On the first run pandas was about 4x faster (2.6s against 11.5s), because Spark pays for JVM start-up and file listing once. pandas run 2 (12.0s) is an outlier I could not explain. This test does not show where pandas breaks: the data fits in memory, so it is not a test of scale.

### Memory test (4 GB cap)

Same 5 files, but all 24 columns, one tool per run, inside a container capped at 4 GB (`spark-4g`, swap disabled).

| Run | Result |
|---|---|
| pandas, 4 GB cap | Killed (exit 137, out of memory) |
| pandas, no cap | 28.7s, peak 6,618 MB (the loaded frame alone is 2,815 MB) |
| Spark, 4 GB cap | 15.7s, same results (18,597,780 trips, $574,906,761.04) |

Spark finished under the cap because it reads only the columns the query uses: the plan's `ReadSchema` has 3 of 24 columns (column pruning). pandas loaded all 24 only because I did not pass `columns=`, and on 3 columns it ran in about 2 seconds in the Day 16 benchmark. So the lesson is that Spark prunes columns for you and pandas needs them selected explicitly. The extra pandas memory is likely copies during `concat` and the filter, which I did not measure.

## dbt

Airflow loads and cleans the data into `clean_yellow_trips`. dbt starts from that table and builds the analytics layer on top, so each tool keeps the job it already did well: the cleaning rules stay in `taxi_rules.py` where pytest covers them, and the models and their tests live in dbt.

| Model | Type | What it is |
|---|---|---|
| `stg_yellow_trips` | view | `clean_yellow_trips` with columns renamed only; reversals are kept |
| `stg_taxi_zones` | view | the TLC zone lookup (seed), columns renamed only |
| `mart_trips_per_hour` | table | trips and revenue per pickup hour and file month, reversals excluded |
| `mart_daily_revenue` | table | trips and revenue per pickup date and file month, reversals excluded |
| `mart_zone_revenue` | table | trips and revenue per pickup zone and file month, with zone names, reversals excluded |

13 data tests: `unique` and `not_null` on `trip_id`; `not_null` on `pickup_at` and `is_reversal`; `unique` and `not_null` on the zone ID; `not_null` on the key columns of every mart; and one singular test, `assert_august_revenue_matches_q04`, which fails if the August revenue in `mart_daily_revenue` differs from 100,779,468.23, the total I verified earlier with the SQL query q04.

Run it from the repo root with the virtual environment active, Postgres running and the password in the `DBT_PG_PASSWORD` variable:
```powershell
pip install -r requirements-dbt.txt
cd dbt\taxi_dbt
dbt seed
dbt build
```
The connection profile lives in `~/.dbt/profiles.yml`, outside the repo, so no password is committed. It reads the password from the environment:
```yaml
taxi_dbt:
  target: dev
  outputs:
    dev:
      type: postgres
      host: localhost
      port: 5433
      user: <user>
      pass: "{{ env_var('DBT_PG_PASSWORD') }}"
      dbname: <db>
      schema: analytics
      threads: 4
```
The models are created in the `analytics` schema; the source is `public.clean_yellow_trips`.

Version note: dbt is pinned in `requirements-dbt.txt` to dbt-core 1.13.0b1, a beta. On dbt-core 1.12.7, `dbt build` enabled dbt State on my machine and opened a browser sign-in page before running any model; I did not find a setting that turned it off reliably, so I stayed on the version that runs without it.

### dbt inside Airflow

The last task of `taxi_pipeline` is `dbt_build`, a BashOperator that runs `/home/airflow/dbt-venv/bin/dbt build --project-dir /opt/airflow/dbt/taxi_dbt` after `load_month`. A failing dbt test fails the task, so it goes through the same retries and alert log as the others.

- dbt is installed in its own virtual environment in the Airflow image, so its packages cannot conflict with Airflow's. `airflow/requirements-dbt.txt` is the same pinned list as `requirements-dbt.txt` without `dbt-state`, the package behind the sign-in page, because a task running in a container has nobody to close that page.
- The compose file mounts `dbt/taxi_dbt` and `dbt/profiles_airflow` read-only. The container profile reads the connection from the `PROJECT_PG_*` variables that `load_month` already uses, so there is no second set of credentials.
- Each run of `dbt build` rebuilds the models for every month in the table, not only the new month. That is fine at this size (about ten seconds in a local run); much larger data would need incremental models.

## Object storage layer

The Spark output (`output/trips_by_date`, Parquet partitioned by pickup date) is also uploaded to S3-compatible object storage running in Docker, and queried with SQL straight from the bucket. I did not have an AWS account for this project, so the storage runs locally. `scripts/upload_to_s3.py` uses boto3 and would target real S3 if `S3_ENDPOINT` is left unset (not tested against AWS).

- Upload: 134 files, 73.1 MB (66 Parquet files plus Spark's checksum and `_SUCCESS` files).
- Query: `scripts/query_bucket.py` reads the bucket with DuckDB (`read_parquet` with hive partitioning).

| pickup_date | trips | revenue |
|---|---|---|
| 2026-08-19 | 104,685 | 3,077,809.76 |
| 2026-08-20 | 136,144 | 4,327,427.23 |
| 2026-08-21 | 100,481 | 3,143,615.01 |

Total revenue over all partitions (reversals excluded) is 100,779,468.23, the same as the Postgres query q04 and the dbt test. The three days above are stored in 6 of the 66 Parquet files.

Run it with the credentials from `.env` (`MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`), passed to the scripts through environment variables:
```powershell
docker compose --env-file .env -f docker\docker-compose.minio.yml up -d
$env:S3_ENDPOINT = "http://localhost:9000"
$env:S3_KEY = "<MINIO_ROOT_USER>"
$env:S3_SECRET = "<MINIO_ROOT_PASSWORD>"
python scripts\upload_to_s3.py
python scripts\query_bucket.py
```

## Tests

The cleaning rules and the file checks are plain functions in `airflow/dags/taxi_rules.py`: `clean_frame` (the cleaning rules), `check_parquet_file` (validation) and `is_not_published_status` (which HTTP statuses mean "not published yet"). `tests/test_taxi_rules.py` tests them with 14 tests.

Run from the repo root with the virtual environment active:
```powershell
pip install -r requirements-dev.txt
pytest -v
```
GitHub Actions runs the same `pytest -v` on Python 3.13 on every push.

The tests use small hand-made tables of a few rows, each built to trigger one rule. Each table is built to trigger one rule, so a failing test points at that rule and the expected result can be checked by eye; the real file has about 3.3 million rows, which is slow to run and makes a failure hard to trace.

Not covered by automated tests: the Postgres load (checked by rerunning a month and comparing the `deleted` and `inserted` counts in the log), the DAG wiring, and the sensor's timing (checked by hand with the `2099-01` run).

## Open questions

- `request_source` is filled for almost all rows without a passenger count (codes such as HV0003 and HV0005). I could not confirm which companies these codes are, or why these rows appear in a yellow-taxi file.
- Whether each negative (reversal) row has a matching original positive trip in the file.
- Zone 79: null-passenger rows are 41.8% of its trips (27.3% elsewhere) and explain its high average miles. They do not explain its low fares: those trips earn $1.82 per mile against $3.71 for null-passenger trips elsewhere. Untested why.
- The May 2026 file has no `request_source` column; June to August have it. I found this when the May load failed with `missing data for column` (the first version of the load assumed a fixed column order, and the three retries failed the same way). The load now reads the column names from each file, so a missing column stays `NULL` and an unknown column fails the load. I did not check when the column was added or whether other months differ.

## How to run

### Prerequisites
- Docker Desktop (running)
- Python 3.13
- Git

### 1. Clone and set up Python
```powershell
git clone https://github.com/Farid22311/nyc-taxi-pipeline.git
cd nyc-taxi-pipeline
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Configure credentials
```powershell
Copy-Item .env.example .env
```
Open .env and set POSTGRES_USER, POSTGRES_PASSWORD and POSTGRES_DB to values of your choice. Never commit .env.

### 3. Download the data
Create the folder and download the file:
```powershell
mkdir data
```
From the [TLC Trip Record Data page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), download the **Yellow Taxi Trip Records** Parquet file for **August 2026** and save it as `data/yellow_tripdata_2026-08.parquet`.

### 4. Start Postgres
```powershell
docker compose --env-file .env -f docker/docker-compose.yml up -d
docker ps
```
You should see that the docker-postgres is running. Postgres is published on port **5433**, not 5432.

### 5. Create the staging table
```powershell
Get-Content sql\create_staging.sql | docker exec -i docker-postgres-1 psql -U <user> -d <db>
```

### 6. Load the data (local)
```powershell
python scripts\load_data.py
```
It takes about 30 seconds and prints the connection settings and the number of rows loaded, which should reach 3,336,716.

### 6b. Load the data (in a container)
Alternative to step 6. Postgres must be running and the staging table must exist.
```powershell
docker compose --env-file .env -f docker/docker-compose.yml run --rm loader
```
The container reaches Postgres by the service name `postgres` on port 5432 (5433 is only the host port). Always pass `--env-file .env`, otherwise Compose recreates Postgres with blank credentials.

### 7. Verify
```powershell
docker exec -it docker-postgres-1 psql -U <user> -d <db> -c "SELECT COUNT(*) FROM staging_yellow_trips;"
```
Expected: `3336716`. Running the loader again keeps the count at 3,336,716, because the script truncates the table first.

### 8. Create and load the clean table
```powershell
Get-Content sql\create_clean.sql | docker exec -i docker-postgres-1 psql -U <user> -d <db>
Get-Content sql\alter_clean.sql  | docker exec -i docker-postgres-1 psql -U <user> -d <db>
Get-Content sql\alter_clean_source_month.sql | docker exec -i docker-postgres-1 psql -U <user> -d <db>
Get-Content sql\load_clean.sql   | docker exec -i docker-postgres-1 psql -U <user> -d <db>
```
`load_clean.sql` can be rerun on its own: it truncates the table and restarts `trip_id` inside one transaction.

### 9. Verify the clean table
```powershell
docker exec -it docker-postgres-1 psql -U <user> -d <db> -c "SELECT COUNT(*) FROM clean_yellow_trips;"
docker exec -it docker-postgres-1 psql -U <user> -d <db> -c "SELECT is_reversal, COUNT(*) FROM clean_yellow_trips GROUP BY 1;"
docker exec -it docker-postgres-1 psql -U <user> -d <db> -c "SELECT has_passenger_count, COUNT(*) FROM clean_yellow_trips GROUP BY 1;"
```
Expected: 3,336,715 rows in total, 14,510 with `is_reversal` true, 921,181 with `has_passenger_count` false.

### 10. Run the analytical queries
```powershell
Get-Content sql\queries\q01_<name>.sql | docker exec -i docker-postgres-1 psql -U <user> -d <db>
```
Replace the file name for each query in `sql/queries/`.

### 11. Build the Spark image
```powershell
docker compose --env-file .env -f docker/docker-compose.yml build spark
```

### 12. Clean with Spark
```powershell
docker compose --env-file .env -f docker/docker-compose.yml run --rm spark python spark_jobs/01_clean.py
```
Expected: 3,336,715 rows, 14,510 reversals, 921,181 without passenger count.

### 13. Aggregate and partition
```powershell
docker compose --env-file .env -f docker/docker-compose.yml run --rm spark python spark_jobs/02_aggregate.py
```
Writes `output/trips_by_date/` with one folder per pickup date.

### 14. Benchmark
Put several monthly files in `data/` (`yellow_tripdata_2026-0X.parquet`), then:
```powershell
docker compose --env-file .env -f docker/docker-compose.yml run --rm spark python spark_jobs/03_benchmark.py
```

### 15. Memory test
```powershell
docker compose --env-file .env -f docker/docker-compose.yml run --rm spark-4g python spark_jobs/04_memory_test.py pandas
docker compose --env-file .env -f docker/docker-compose.yml run --rm spark-4g python spark_jobs/04_memory_test.py spark
```
Exit code 137 for pandas means the container ran out of memory, which is the expected result.

### 16. Airflow
Airflow runs from its own folder and its own Compose project, separate from Postgres and Spark. The `airflow/docker-compose.yaml` is the official file for Airflow 3.3.0, with `AIRFLOW__CORE__LOAD_EXAMPLES` set to `'false'`.

Run everything from inside `airflow/`, so that `dags/` sits next to the compose file (a nested `airflow/airflow/dags` folder is not mounted and the DAG is never found):
```powershell
cd airflow
mkdir dags, logs, plugins, config
Set-Content -Path .env -Value "AIRFLOW_UID=50000" -Encoding ascii
Get-Content ..\.env | Where-Object { $_ -match '^POSTGRES_(USER|PASSWORD|DB)=' } | ForEach-Object { $_ -replace '^POSTGRES_','PROJECT_PG_' } | Add-Content .env
docker compose build
docker compose up airflow-init
docker compose up -d
docker compose exec airflow-scheduler airflow dags list
```
`docker compose build` builds the custom image from `airflow/Dockerfile` before the first `up`, and again whenever `airflow/requirements.txt` changes. Run these commands in a terminal; never paste them into a file (Compose reads `.env` as variables and fails on anything else).
Open http://localhost:8080 and log in as `airflow` / `airflow`. New DAGs start paused: switch `hello_dag` on, then trigger it. Expected: three green tasks (`start`, `hello`, `end`).

If a DAG file you add does not show up, the dag-processor rescans the folder only every few minutes. Run `docker compose restart airflow-dag-processor` to force it.

The compose file mounts two folders into the Airflow containers: `airflow/dags` and `../data` (the repo's `data/` folder). Both lines go under `volumes:`:
```
    - ${AIRFLOW_PROJ_DIR:-.}/dags:/opt/airflow/dags
    - ${AIRFLOW_PROJ_DIR:-.}/../data:/opt/airflow/data
```
Check both mounts from inside a container (`dags` must show the DAG files and `data` the Parquet files):
```powershell
docker compose exec airflow-scheduler ls /opt/airflow/dags
docker compose exec airflow-scheduler ls /opt/airflow/data
```

Trigger `taxi_pipeline` in the UI and enter a `month` such as `2026-08`. The tasks run in order: `wait_for_file`, `download_month`, `validate_file`, `transform_month`, `load_month`, `dbt_build`. The downloaded file lands in `data/downloads/` and the cleaned file in `data/clean/`, not in `data/`, so the Spark and benchmark file patterns still match only the original files. Running the same month twice skips the download (the file already exists), and downloads and cleaned files are written to a `.part` file and renamed only when complete. The load deletes the month's rows and inserts the new ones in one transaction. For `2026-08` the `load_month` log should show `deleted 3336715 rows, inserted 3336715 rows` on every run. Check the table:
```powershell
docker exec -it docker-postgres-1 psql -U <user> -d <db> -c "SELECT source_month, COUNT(*), COUNT(*) FILTER (WHERE is_reversal) AS reversals FROM clean_yellow_trips GROUP BY 1 ORDER BY 1;"
```

#### Schedule and backfill
`taxi_pipeline` runs monthly (`schedule="@monthly"`, `catchup=False`). Each run processes the month of its data interval, so the run for the interval that starts on 1 August loads `2026-08`. The `month` parameter is only an override for manual runs; leave it empty for scheduled and backfilled runs. A manual run needs the month typed in.

Past months are loaded with a backfill, one month at a time (`--max-active-runs 1`):
```powershell
docker compose exec airflow-scheduler airflow backfill create --dag-id taxi_pipeline --from-date 2026-05-01 --to-date 2026-08-01 --dry-run
docker compose exec airflow-scheduler airflow backfill create --dag-id taxi_pipeline --from-date 2026-05-01 --to-date 2026-08-01 --reprocess-behavior none --max-active-runs 1
```
`--dry-run` lists the dates without creating runs. `--reprocess-behavior none` skips any date that already has a run, `failed` re-runs only failed runs, and `completed` re-runs everything (use it after changing the transform rules). Running the same backfill twice creates no new runs, and a re-run month gives the same rows, because the load deletes the month and inserts it in one transaction.

The scheduler also creates a run for the latest finished month, and TLC publishes a month about two months late. The first task, `wait_for_file`, is a sensor (`mode="reschedule"`): every 6 hours it sends a `HEAD` request for the month's file and lets the run continue once the file exists (it passes at once if the file is already in `data/downloads/`). HTTP 403 and 404 count as "not published yet", any other error fails the task. After 14 days without the file the sensor times out, and the timeout is not retried.

When a task fails for good (after its retries), a callback appends one JSON line (time, DAG, task, run, error) to `data/alerts.log`. I tested both with the month `2099-01` and short timers: the sensor waited, timed out after 125 seconds against a 120 second limit, and the alert line was written.

Limitation: `max_active_runs=1`, so a run waiting for a late file also holds up the next month's run. A cleaner design shifts the target month back by TLC's usual delay, so the sensor is only a safety net; I have not built that because it changes how backfill dates map to months.

The Airflow containers reach the project Postgres (the one from step 4, which must be running) through `host.docker.internal:5433`, the host port, with credentials from `airflow/.env` as `PROJECT_PG_USER`, `PROJECT_PG_PASSWORD` and `PROJECT_PG_DB`. The service name `postgres` cannot be used here: inside the Airflow Compose project it is Airflow's own metadata database. The compose file passes these values to the containers with the `PROJECT_PG_*` lines under `environment:` and uses `image: airflow-custom:3.3.0` with `build: .`. Check the route from the worker (expected: `(3336715,)`):
```powershell
docker compose exec airflow-worker python -c "import os, psycopg; c = psycopg.connect(host=os.environ['PROJECT_PG_HOST'], port=os.environ['PROJECT_PG_PORT'], dbname=os.environ['PROJECT_PG_DB'], user=os.environ['PROJECT_PG_USER'], password=os.environ['PROJECT_PG_PASSWORD']); print(c.execute('SELECT COUNT(*) FROM clean_yellow_trips').fetchone())"
```

Stop with `docker compose down`. Do not add `--volumes` unless you want to delete Airflow's database and run history.

### 17. dbt
Postgres must be running and `clean_yellow_trips` must hold at least one month (steps 4 to 8, or the Airflow DAG). Create the profile shown in the dbt section, then:
```powershell
pip install -r requirements-dbt.txt
cd dbt\taxi_dbt
$env:DBT_PG_PASSWORD = "<your POSTGRES_PASSWORD>"
dbt debug
dbt seed
dbt build
```
`dbt debug` should end with `All checks passed!`, and `dbt build` with `ERROR=0`. The zone lookup is a CSV in `dbt/taxi_dbt/seeds/`, downloaded from the TLC trip record page. To browse the models and the lineage graph: `dbt docs generate`, then `dbt docs serve --port 8081` (Airflow uses 8080).

In Airflow, the `dbt_build` task runs the same `dbt build` inside the container. Rebuild the image after changing `airflow/requirements-dbt.txt` (`docker compose build` in `airflow/`), and check the connection from the worker with:
```powershell
docker compose exec airflow-worker /home/airflow/dbt-venv/bin/dbt debug --project-dir /opt/airflow/dbt/taxi_dbt
```