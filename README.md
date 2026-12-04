# NYC Taxi Data Lake — End-to-End Data Engineering Project

An end-to-end, batch data platform for the NYC TLC trip records (Yellow, Green, FHV and High-Volume FHV). Raw monthly Parquet files go in one end and trusted, dimensional, dashboard-ready data comes out the other, with **schema contracts, data quality gates, quarantine, idempotent reruns, run auditing and failure alerting** built into every run.

**Stack:** HDFS · Parquet · Apache Spark (PySpark) · Apache Airflow · Great Expectations · Hive Metastore · HiveServer2 · Hive on Tez · Apache Superset · PostgreSQL · pytest

![NYC Taxi pipeline architecture](Architecture/NYC%20Taxi%20-%20Pipeline%20Architecture.png)

---

## Table of contents
1. [Architecture and Technical Documents](#1-architecture-and-technical-documents)
2. [Why this project exists](#2-why-this-project-exists)
3. [Architecture at a glance](#3-architecture-at-a-glance)
4. [Data sources and profiling findings](#4-data-sources-and-profiling-findings)
5. [Storage layers](#5-storage-layers)
6. [Pipeline flow and orchestration](#6-pipeline-flow-and-orchestration)
7. [Idempotency and reprocessing](#7-idempotency-and-reprocessing)
8. [Loading strategy: monthly batch](#8-loading-strategy-monthly-batch)
9. [Schema evolution and the schema contract gate](#9-schema-evolution-and-the-schema-contract-gate)
10. [Data quality: quarantine and the Great Expectations gate](#10-data-quality-quarantine-and-the-great-expectations-gate)
11. [Dimensional model](#11-dimensional-model)
12. [Metadata layer, serving and BI](#12-metadata-layer-serving-and-bi)
13. [Dashboards](#13-dashboards)
14. [Pipeline control table and monitoring](#14-pipeline-control-table-and-monitoring)
15. [Alerting](#15-alerting)
16. [Known limitations](#16-known-limitations)

---

## 1. Architecture and Technical Documents
| Document Name | Purpose | Link |
|---|---|---|
| NYC Taxi - Data Pipeline Architecture | Describes the all taken design decision choices in all details . | [Data Pipeline Architecture](Architecture/NYC%20Taxi%20-%20Data%20Pipeline%20Architecture.docx) |
| Data Modeling Document | Documents the dimensional data model, fact tables, dimension tables, grain, relationships, and modeling decisions. | [Data Modeling Document](Architecture/Data%20Modeling%20Document.docx) |
| Reporting needs for Q1 | Defines the business reporting requirements, dashboard needs, and analytical questions that guide the data model and reporting layer. | [Reporting Needs for Q1](Architecture/Reporting%20needs%20for%20Q1.docx) |

## 2. Why this project exists

The project is built around a realistic request simulation. The VP of Fleet Operations asked Data Engineering for visibility across Yellow cabs, Green cabs and the Uber/Lyft data:

| # | Ask | Outcome of the feasibility review |
|---|---|---|
| 1 | **Demand Heatmap**: where and when rides happen, filterable by day of week, time of day, borough and zone | Doable for all four sources |
| 2 | **Revenue Performance**: monthly revenue by service type, payment method and airport trip | Partially doable, scoped per source by schema availability |
| 3 | **Driver Payout Fairness**: driver pay vs rider fare vs trip length and time, Uber vs Lyft | Doable for HV-FHV only |
| 4 | **Fleet Idle / Supply-Demand**: where cars sit idle | Doable for all four sources, with documented caveats |
| 5 | **Trip Quality / Data Health**: how much of each source is trustworthy, with rejects broken down by rule | Doable as a by-product of the quarantine process |

The data had real problems (corrupted distances, mirrored negative fares, missing locations, vendor-specific gaps), so the pipeline does not just move data. It **proves the data is fit for use before anyone sees it**, and it tells the business how much of each source it can trust.

---

## 3. Architecture at a glance

| Concern | Choice |
|---|---|
| Storage | HDFS (local VM cluster), Parquet everywhere |
| Layers | STG → Bronze → Silver (+ Error/Quarantine) → Gold |
| Processing | Python scripts and PySpark jobs, run on the cluster host and triggered from Airflow |
| Orchestration | Airflow, one DAG per source, monthly batch, On Failure Alert Supported |
| Quality Gates | Hand-rolled schema contract gate (Bronze → Silver), Great Expectations quality gate (Silver → Gold) |
| Metadata | Hive Metastore, external tables over Gold only |
| Serving | HiveServer2 → Hive (parse and plan) → Tez (execute) → Parquet on HDFS |
| BI | Apache Superset |
| Run auditing | `pipeline_control.run_log` in PostgreSQL |
| Alerting | Email on any gate or task failure |

**Read path (BI side):**

```
Superset → HiveServer2 → Hive (parse + plan) → Tez (executes) → Parquet on HDFS
                               ↑
                          Metastore (schema, partition list)
```

**Environment notes:**

- Spark jobs run on the cluster host. Airflow runs in containers and triggers the jobs over SSH; Airflow only orchestrates.
- The control-table database must be reachable from both the Airflow containers and the host that runs the Spark jobs (one hostname that resolves in both, or one connection string per environment supplied through configuration).

---

## 4. Data sources and profiling findings

Four TLC sources, each delivered as one Parquet file per month:

| Source | File name pattern | Notes |
|---|---|---|
| Yellow Taxi | `yellow_tripdata_YYYY-MM` | Vendor, rate code, payment type, fares and fees |
| Green Taxi | `green_tripdata_YYYY-MM` | Same family as Yellow, no airport fee field |
| FHV | `fhv_tripdata_YYYY-MM` | Bases and locations only, **no fare or payment fields** |
| HV-FHV (Uber/Lyft) | `hvfhv_tripdata_YYYY-MM` | About 20.9M rows for January 2026 |

Profiling was done before any design decision. Yellow and Green got the full investigation. FHV and HV-FHV got a lighter pass sufficient to drive the pipeline and model design.

### Data Profiling Documentation

| Source Type | Findings Doc (Markdown) | Report Doc (HTML) | Notebook |
|---|---|---|---|
| Yellow | [Yellow-Taxi-Profile.md](data_profiling/md/Yellow-Taxi-Profile.md) | [Yellow_report.html](data_profiling/reports/Yellow_report.html) | [Yellow_profile.ipynb](data_profiling/Notebook/Yellow_profile.ipynb) |
| Green | [Green-Taxi-Profile.md](data_profiling/md/Green-Taxi-Profile.md) | [green-report.html](data_profiling/reports/green-report.html) | [Green-Profile.ipynb](data_profiling/Notebook/Green-Profile.ipynb) |
| FHV | [FHV-Taxi-Profile.md](data_profiling/md/FHV-Taxi-Profile.md) | [fhv-report.html](data_profiling/reports/fhv-report.html) | [FHV.ipynb](data_profiling/Notebook/FHV.ipynb) |
| HVFHV | [HVFHV-Taxi-Profile.md](data_profiling/md/HVFHV-Taxi-Profile.md) | [hvfhv-report.html](data_profiling/reports/hvfhv-report.html) | [High_Volumn_FHV.ipynb](data_profiling/Notebook/High_Volumn_FHV.ipynb) |
---

**Note: Run the python notebook scripts to generate the HTML Reports**

## 5. Storage layers

Four layers on HDFS. All files are **Parquet** (columnar storage, so queries read only the columns they need, strong compression, and the schema travels with the file).

```
STG ──▶ Bronze ──▶ Silver ──▶ Gold
                     └──▶ Error / Quarantine
```

### STG (staging)

The source system drops files here under an agreed name and format. Delivery into STG is the data owners' responsibility and is out of scope for this pipeline; the pipeline starts from this point.

```
/{service_type}/{service_type}_tripdata_YYYY-MM
```

### Bronze (raw)

An untouched copy of what arrived, partitioned by **Service Type** and  **loading month**, derived from the file name.

```
bronze/{SOURCE}/date=YYYY-MM/{service_type}_tripdata_YYYY-MM.parquet
```

![BronzeLayer](/Architecture/bronze_layer.png)



Bronze always lands raw data as is. The schema gate decides whether Silver may process it, so the raw evidence is preserved even when the data turns out to be wrong, So on schema correction no need for loading again.

### Silver (cleaned) and Error / Quarantine

Spark reads Bronze, applies cleaning and business rules, and **splits every row into one of two outputs**:

```
silver/{SOURCE}/CLEANSED_{SOURCE}/date=YYYY-MM/{SOURCE}_YYYY-MM.parquet
silver/{SOURCE}/ERROR/date=YYYY-MM/ERROR_{SOURCE}_YYYY-MM.parquet
```

Rows that fail a business rule go to Error/Quarantine along with the rule that failed, so nothing is silently dropped and the Data Health dashboard can report rejections by rule.

![Silver Layer](/Architecture/silver_layer.png)

### Gold (dimensional model)

Dimensions and facts, partitioned by loading month:

```
gold/{dim_or_fact_name}/{partition_stratgy}/data.parquet
```

Some dimensions do not get new data on each run. Static ones such as `service_type_dim` and `payment_type_dim` are filled once.


![Gold Layer](/Architecture/gold_layer.png)

---

## 6. Pipeline flow and orchestration

Airflow orchestrates **four independent DAGs, one per source** (Yellow, Green, FHV, HV-FHV), each run monthly. Every DAG has the same shape:

```mermaid
flowchart LR
    S[start_run] --> B[Load Bronze]
    B --> G1[Schema contract gate]
    G1 --> T[Silver transform and quarantine]
    T --> G2[Great Expectations quality gate]
    G2 --> Gold[Gold build: dims and facts]
    Gold --> M[Register partitions in Hive Metastore]
    M --> OK[mark_success]
    G1 -. fail .-> F[mark_failed and alert email]
    G2 -. fail .-> F
```

| Step | What happens |
|---|---|
| `start_run` | Checks no run is already in progress, determines the next month to load (last successful month + 1), writes a `started` row to the control table |
| Load Bronze | Moves the raw file from STG into Bronze (write to temp, atomic rename) |
| Schema contract gate | Compares the incoming schema against the versioned contract |
| Silver transform | Cleaning plus quarantine split |
| Great Expectations gate | Verifies the business rules actually held on Silver's clean output |
| Gold build | Fills dimensions and facts |
| Register partitions | Makes the new Gold partitions visible to Hive and Superset |
| `mark_success` / `mark_failed` | Writes the final status and finish time to the control table |

**Implementation notes**

- The DAG is a **plain linear chain** (`task1 >> task2 >> ...`). Airflow's default behaviour already stops downstream tasks when a task fails, so no branching operator is needed. The only addition is alerting, through `on_failure_callback` or an email task with `trigger_rule="one_failed"`.
- `mark_success` uses `all_success`, so the status `success` is written only after every upstream task has passed. `mark_failed` uses `one_failed`.
- `max_active_runs=1` prevents overlapping runs of the same pipeline.
- The loading month is returned by `start_run` through XCom and injected into task commands with Jinja (`{{ ti.xcom_pull(task_ids='start_run') }}`), together with the run id (`{{ run_id }}`).
- **One DAG per source** because nothing is shared across sources: separate files, separate schema contracts, separate business rules. A failure, backfill or contract change in one source has zero blast radius on the others.

![Airflow DAG run](Architecture/dag_run.png)

---

## 7. Idempotency and reprocessing

**Rerunning any month must produce the same single, correct result: no duplicates, no half-written data.**

| Layer | Strategy |
|---|---|
| STG | The source system's responsibility, out of scope |
| Bronze | **Implemented Using Two Steps:**<br>1. **Move:** Execute an HDFS move command through Python `subprocess` and check the process exit code to verify successful execution.<br>2. **Rename:** Rename the HDFS path to its target location. This is a lightweight NameNode metadata operation that updates the namespace pointer without physically copying or moving the underlying data blocks. |
| Silver and Gold | `mode("overwrite")` with **dynamic partition overwrite** and **commit algorithm v1** |

### Silver and Gold write configuration

```
.mode("overwrite")
spark.sql.sources.partitionOverwriteMode = dynamic
mapreduce.fileoutputcommitter.algorithm.version = 1
```

| Setting | What it guarantees |
|---|---|
| `mode("overwrite")` | A rerun replaces data instead of appending duplicates |
| `partitionOverwriteMode = dynamic` | Only the partitions present in the incoming data are replaced; every other partition is left alone (static mode would wipe every partition in the table) |
| `algorithm.version = 1` | **Two-phase commit.** Every task writes to a temp directory, and only when the whole job succeeds is the output moved into the final partition path in one step. A crash leaves the old data untouched instead of a half-written partition (v2 commits per task, so a failed job can leave partial output visible) |

These settings cover the mechanics of a safe overwrite. Idempotency as a whole also depends on the transformation code itself: overwrite rather than append, **deterministic** logic (no timestamps or random values baked into business columns), and a partition key that matches the data being reprocessed.

---

## 8. Loading strategy: monthly batch

- **Batch at monthly level.** On the first day of each month the previous month is loaded.
- Partition grain in storage is the loading month (`date=YYYY-MM`).
- One DAG run is one source for one month.

**Why monthly and not simulated daily slices?** This was a deliberate learning decision. Processing about 20M rows in one shot is where real Spark problems appear: data skew, shuffle spill, executor out-of-memory errors, and one task running far longer than its peers in the Spark UI. Daily slices of roughly 700K rows would mostly run without stressing the engine, trading away the harder Spark performance-tuning practice for extra orchestration practice. Reruns of a whole month raise the stakes on getting the overwrite and commit behaviour right, which is why section 6 matters.

---

## 9. Schema evolution and the schema contract gate

Real sources change underneath you (for example `cbd_congestion_fee` only appears in later files). The pipeline treats the schema as a **contract** and checks it before trusting any data.

**The contract**

- The first month of source data (Feb 2019) is treated as the formally agreed schema, as if agreed in a meeting with the source team.
- It lives as a **versioned file in the repo** (JSON or YAML) defining expected columns, types and nullability per source.

**The gate**

- A dedicated task between Bronze and Silver compares the incoming month's actual schema with the contract. It is hand-rolled: a Spark schema comparison is a few dozen lines, and a library would be overkill for a binary structural check.
- Detected uniformly: **new column**, **missing column**, **changed data type**.

**Response policy**

- Any mismatch: **the pipeline halts and an alert is sent.** No graduated response for now, a conservative choice that accepts some alert fatigue so that a dangerous change (such as a silent type change that still runs but produces wrong numbers) is never missed.
- No mismatch: the pipeline continues into Silver.

**Resolution loop**

1. The data engineer investigates the flagged difference.
2. Decides whether it is a legitimate source change or a defect.
3. Legitimate: update the contract file and **commit it to git** with the reason (for example "accept `cbd_congestion_fee` from 2025-01 onward"). The commit history is the audit trail of when and why the agreed schema changed.
4. Defect: escalate to the source team, contract unchanged.
5. The pipeline resumes once the contract or the data is fixed.

**Why this matters:** schema drift becomes a proactive, auditable checkpoint. The data team finds out about unannounced source changes before analysts or the business do. When they find the dashboard not updated.

---

## 10. Data quality: quarantine and the Great Expectations gate

Two separate mechanisms, deliberately kept apart so a bug in one cannot blind the other:

| | Silver quarantine | Great Expectations gate |
|---|---|---|
| **Position** | Inside the Bronze → Silver transformation | Silver → Gold |
| **Job** | **Does** the separation: bad rows go to Error/Quarantine, good rows to Cleansed | **Verifies** that the separation worked: asserts the clean output really satisfies the rules |
| **Tool** | PySpark | Great Expectations |
| **If it fails** | Rows are routed, the pipeline continues | Pipeline halts and alerts |


### Failure semantics of the quality gate

If Great Expectations finds a violation in data that was supposed to be clean already, that is **not routine**: it means the quarantine logic has a bug or something unexpected is happening. So:

- The pipeline **halts and sends an email alert**, the same hard-stop posture as the schema gate.
- After the root cause is fixed, the pipeline is re-triggered **from the quality gate step**, not from the start. Silver's output does not need to be recomputed, only re-validated.

Halting versus a softer response is a policy choice that depends on organizational risk tolerance. This project deliberately chose the conservative, correctness-first option for both gates.

### Data Health reporting falls out for free

Every quarantined row records the rule it failed and a processing timestamp. The Trip Quality / Data Health report is just an aggregation of that metadata: rows ingested, rows clean, rows quarantined by rule, and quarantine rate per source and per rule over time.


![Error Summary Table](/Architecture/error_summary.png)


---

## 11. Dimensional model

Star schema in Gold: **10 conformed dimensions** and **4 fact tables**, one fact per dashboard.

**[Data Modeling Documentation For Details](/Architecture/Data%20Modeling%20Document.docx)**

![Analytical data warehouse ERD](Architecture/NYC_Taxi_Enterprise_ERD_High_Resolution.png)

### Dimensions

| Dimension | Key | Attributes |
|---|---|---|
| `Date_dim` | `date_key` | date, year, month, day, day_of_week |
| `Service_type_dim` | `service_type_key` | service_type_code, service_type_desc (Y / G / FHV / HV-FHV) |
| `Zone_dim` | `zone_key` | zone_id, zone_name, borough (borough is derived from the TLC zone lookup, it is not native to any source) |
| `Payment_type_dim` | `payment_type_key` | payment_type_desc (cash, card, etc.) |
| `Vendor_dim` | `vendor_key` | vendor_id, vendor_name, vendor_type |
| `Ratecode_dim` | `ratecode_key` | ratecode_id, ratecode_desc |
| `Trip_type_dim` | `trip_type_key` | trip_type_code, trip_type_desc |
| `Hvfhv_base_dim` | `hvfhv_base_key` | license_num, base_name |
| `Time_dim` | `time_key` | time, hour, minute |
| `Platform_dim` | `platform_key` | platform_code, platform_desc (HV0003 Uber, HV0005 Lyft, NA for non-HV-FHV rows) |

### Facts

| Fact Name | Grain | Partition Strategy | Dashboard Name |
|---|---|---|---|
| `trip_fact` | One row per trip (all four sources) | `service_type_key` → `pick_date_key` | Trip Analytics & Trends (Dashboard 1) |
| `revenue_fact` | One row per trip | `service_type_key` → `pick_date_key` | Rider Revenue Analysis (Dashboard 2) |
| `hvfhv_fact` | One row per HV-FHV trip | `hvfhs_license_num_key` → `pick_date_key` | Driver Pay & Platform Economics (Dashboard 3) |
| `zone_fact` | One row per Zone × Service Type × Date × Hour | `service_key` → `zone_key` | Zone-Level Demand & Activity Analysis (Dashboard 4) |



### Bus matrix
![Bus Matrix](/Architecture/bus_matrix.png)

## 12. Metadata layer, serving and BI

### Hive Metastore

The Metastore is a catalog of table definitions, kept separate from the files themselves. Gold dimensions and facts are registered as **external tables** over the Parquet folders.

Why a catalog exists at all:

- **Fail fast.** A query that references a nonexistent column is rejected at plan time against the declared schema, before any cluster work is burned.
- **Table identity.** A table such as `trip_fact` is hundreds of partition folders. The Metastore is the authoritative record of which folders belong to which table, so users query a table name instead of HDFS paths.
- **Partition pruning.** Partition values are encoded in folder names (`date=YYYY-MM`), so the engine can discard non-matching folders from a directory listing alone, without opening any file.

How it learns about new data:

- The Metastore is a **passive record**, not a filesystem watcher. A new partition folder on disk is invisible to Hive until registered.
- Registration is an **explicit command** (`MSCK REPAIR TABLE`, `ALTER TABLE ... ADD PARTITION`, or Spark's `recoverPartitions()`) run as **its own task at the end of the DAG**.
- **Only Gold is registered.** Silver is an internal working layer, not something BI tools touch.
- Registration runs **after Gold finishes building**. Since Gold only builds after the quality gate passes, an unvalidated partition can never become visible to Hive or Superset. The dependency chain makes the unsafe ordering unreachable, the same principle as the two-phase commit: nothing partial or unverified becomes visible.

Dimensions are small and unpartitioned in practice, so registering one is a one-time `CREATE EXTERNAL TABLE`. Facts need the one-time create plus partition registration after each run.

![Hive Metestore](/Architecture/hive_metastore.png)

### Serving and BI

Superset connects through HiveServer2, which receives the query and manages sessions. Hive parses it and consults the Metastore for schema and partition list, then plans it. Tez executes the plan on the cluster, reading Parquet directly from HDFS. Results travel back through HiveServer2 to Superset.

**What the pipeline saves the dashboard author:**

- **Trust.** Cleaning and quarantine happen once, in Silver, and are verified by the quality gate. Without the pipeline every analyst cleans differently and dashboards disagree.
- **One definition of everything.** A zone name, borough or platform lives in exactly one dimension row.
- **Pre-aggregation where it counts.** `zone_fact` already holds counts at Zone × Service × Date × Hour, so Dashboard 4 reads a small table instead of scanning tens of millions of trips.
- **Cheap joins.** Dimensions are tiny (roughly 265 zones, a handful of platforms), integer-keyed and broadcast-friendly.
- **Fast reads.** Partition pruning plus columnar Parquet.

If dashboard authors still find joins painful, a pre-joined wide view or a Superset virtual dataset can sit on top of the star schema without changing it.

---

## 13. Dashboards

| # | Dashboard | Fact | Scope |
|---|---|---|---|
| 1 | **Trip Analysis / Demand Heatmap** | `trip_fact` | Where and when rides happen, filter by day of week, time of day, borough and zone. All four sources. FHV rows missing locations cannot appear (known limitation) |
| 2 | **Revenue Performance** | `revenue_fact` | Monthly revenue by service type, payment method and airport flag. **FHV excluded entirely** (no fare fields). Payment-method breakdown is **Yellow + Green only**. Airport flag is offered for Yellow and HV-FHV, not Green |
| 3 | **Driver Payout Fairness** | `hvfhv_fact` | Driver pay vs rider fare vs trip length and time, Uber vs Lyft. HV-FHV only |
| 4 | **Fleet Idle / Supply-Demand Imbalance** | `zone_fact` | Pickup vs drop-off counts per zone and hour. All four sources, rows without a zone are quarantined |

## 14. Pipeline control table and monitoring

Airflow reports whether tasks ran, and idempotent writes make reruns safe. Neither records **facts about the data**: how many rows arrived, how many were cleaned or rejected, how far a run got. The control table keeps these facts in one small table.

**Problems it solves**

- **Green does not mean healthy.** A run can finish green with zero rows loaded.
- **Check results disappear.** Reconciliation and gate results are not stored after the run.
- **Expensive lookups.** Finding the last loaded month by scanning large tables wastes resources.
- **No baseline for alerts.** Without history of volumes and durations there is nothing to compare a run against.

**Table:** `pipeline_control.run_log`, one row per Airflow run, keyed by `run_id`. A rerun overwrites its own row.

| Column | Type | Description |
|---|---|---|
| `run_id` | TEXT (PK) | Airflow run id, links the row to the Airflow UI and logs |
| `pipeline_name` | TEXT | Source pipeline, for example `yellow_taxi` |
| `loading_date` | DATE | Month being loaded (first day of month) |
| `source_count` | BIGINT | Rows read from the source (written at ingestion) |
| `cleansed_count` | BIGINT | Rows written to Silver |
| `error_count` | BIGINT | Rows sent to Error / Quarantine |
| `status` | TEXT | `started`, `success` or `failed` |
| `started_time` | TIMESTAMPTZ | Set by the first task |
| `finished_time` | TIMESTAMPTZ | Set by the final task |

![Pipeline control table](Architecture/control_table.png)

**Run lifecycle:** `start_run` inserts the row, ingestion writes `source_count`, transformation writes `cleansed_count` and `error_count`, the gates and Gold load run, and the final task writes the final status.

**Safeguards**

| Situation | Behaviour |
|---|---|
| Run already in progress | `start_run` stops the new run if another run for the same pipeline is `started` and younger than the timeout |
| Stale `started` row | Older than the timeout (about 1.5 times the average runtime): marked `failed`, the new run continues |
| Rerun or clear in Airflow | Same `run_id` overwrites its row (status back to `started`, counts reset) |
| Reconciliation | On finish, `success` is downgraded to `failed` if `source_count ≠ cleansed_count + error_count` |

**Monitoring queries:** next month to load (max `loading_date` + 1 month where `status = success`), volume alert (compare `source_count` with the average of the last 7 successful runs, for example ±50%), rejection rate (`error_count / source_count` vs recent average), and duration (`finished_time − started_time` vs recent average).

**Storage decisions**

- **PostgreSQL, not HDFS.** The row is updated several times per run, and HDFS files cannot be edited in place, so each update would rewrite files and create many small ones.
- **Separate schema, not Airflow's metadata tables.** The control table's lifetime must be independent of the orchestrator, which can be upgraded, rebuilt or replaced.

---

## 15. Alerting

Any gate failure or task failure triggers an email to the data engineer, and the control table records the run as `failed`. Gate failures halt the pipeline, so nothing downstream runs and nothing unverified reaches Gold.

![Failure alert email](Architecture/error_mail_notification.png)

---


## 16. Known limitations

**Control table**

- A hard crash (worker or server killed) can leave a `started` row, and the timeout rule is the safety net.
- A rerun overwrites its row, so only the latest attempt per `run_id` is kept. A history table can be added if per-attempt history is needed.
- Volume and rejection-rate alerts need a few successful runs before their averages are meaningful.
