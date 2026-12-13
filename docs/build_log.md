# Build Log: Luzon WESM Price Pipeline (`wesm-etl`)

A plain-English log of each milestone, real bugs hit along the way, key engineering trade-offs, and how AI was used during development.

---

## M1 — Environment, Docker Networking & Iceberg Setup

1. **Step / Milestone:**
   Set up two Docker containers (`apache/spark:3.5.3-python3` + Iceberg 1.8.1 runtime JAR, and `postgres:16-alpine`) on a shared user-defined Docker bridge network (`wesm-net`), separated raw/warehouse data into a mounted `./data` folder outside `src/`, and verified both Postgres connectivity and an Iceberg smoke test.

2. **Problems Encountered & Fixes:**
   - **`pip freeze` version mismatch:** Running `pip freeze` from Fedora (Python 3.13+) wrote `numpy==2.5.5`, which broke `docker build` because `apache/spark:3.5.3-python3` runs Python 3.8 (max NumPy `1.24.4`). **Fix:** Kept `requirements.txt` minimal with only top-level packages (`pandas`, `psycopg2-binary`) so Docker resolves Python 3.8-compatible versions.
   - **`ModuleNotFoundError: No module named 'pyspark'` inside Spark image:** Running `CMD ["python3", "main.py"]` skipped `/opt/spark/python` on `PYTHONPATH`. **Fix:** Switched `CMD` to `["/opt/spark/bin/spark-submit", "main.py"]`, which configures `PYTHONPATH` and loads `/opt/spark/jars/` automatically.
   - **Mount & SELinux syntax:** Initially ran `-v data /app` (space instead of `:`, overwriting `/app`). **Fix:** Mounted `./data` cleanly with `-v "$(pwd)/data:/app/data:Z"` (`:Z` for Fedora SELinux).

3. **Key Trade-Off / Lesson:**
   Used Iceberg's local **Hadoop catalog** (metadata stored as files in `data/warehouse/`) instead of a separate Hive Metastore or REST catalog server. This keeps the stack transparent and lightweight while making a cloud migration (e.g., AWS Glue or Iceberg REST) a 3-line Spark config change.

4. **AI Collaboration Note:**
   AI helped pick the matching Spark/Scala Iceberg JAR (`3.5_2.12:1.8.1`), explain the `spark-submit` vs `python3` behavior, and debug the Python 3.13-to-3.8 dependency mismatch. I set up the Docker network, containers, directory layout (`src/` vs `data/`), inspected the raw IEMOP CSVs in a Jupyter notebook, and ran all container/networking tests.

---

## M2 — Bronze Ingestion & Quarantine (DLQ)

1. **Step / Milestone:**
   Built `src/schemas.py` with explicit `StructType` read schemas (`LWAP_BRONZE_SCHEMA`, `STLP_BRONZE_SCHEMA`) and `src/bronze.py` using Spark `PERMISSIVE` mode + `_corrupt_record` to route broken rows to `local.bronze.quarantine` while persisting valid rows to `local.bronze.lwap` (1,152 rows) and `local.bronze.stlp` (14,856 rows).

2. **Problems Encountered & Fixes:**
   - **IEMOP trailing commas:** Every CSV row ends with an extra comma, creating a blank trailing column (`Unnamed: 5` in LWAP, `Unnamed: 9` in STLP). Without accounting for it, Spark's strict schema flags every row as corrupt. **Fix:** Added a `_trailing` placeholder field in `schemas.py` and dropped it after filtering valid rows.
   - **`EOF` footer rows:** Both CSVs end with a literal `EOF` line. **Fix:** `PERMISSIVE` mode captured both `EOF` rows into `_corrupt_record`, which `split_bronze_quarantine` routed cleanly into `local.bronze.quarantine` (2 rows total) instead of crashing or leaking nulls downstream.
   - **Numeric types in `STLP`:** Initially left `SCHED_MW` and `LMP_*` components as `StringType`; updated them to `DoubleType` so non-numeric values trigger `_corrupt_record` at ingestion.

3. **Key Trade-Off / Lesson:**
   Kept date/time columns (`RUN_TIME`, `TIME_INTERVAL`) as `StringType` in Bronze instead of `TimestampType` because IEMOP drops `12:00:00 AM` on midnight rows. Enforcing `TimestampType` in Bronze would silently null or reject valid midnight records; keeping them as strings preserves raw fidelity and pushes format normalization to Silver. Also split responsibilities cleanly: Bronze quarantine handles **structural/parse errors**, while Silver quarantine handles **nulls and business rules**.

4. **AI Collaboration Note:**
   AI walked through Spark's `PERMISSIVE` + `.cache()` requirement and suggested the `_trailing` placeholder and unified 5-column quarantine schema (`unionByName`). I discovered the raw CSV quirks during exploration, wrote `schemas.py`, `bronze.py`, and the `main.py` wiring, and verified row counts and Iceberg tables on disk.

---

## M3 — Silver Cleaning, Silver Quarantine & Idempotent `MERGE INTO`

1. **Step / Milestone:**
   Built `src/silver.py` to parse mixed WESM timestamps (`M/d/yyyy h:mm:ss a` + midnight fallback `M/d/yyyy`), standardize LWAP region codes (`CLUZ → LUZON`, `CVIS → VISAYAS`, `CMIN → MINDANAO`, `SYSTEM`), classify STLP resources (`LOAD` / `GENERATOR` / `ZERO`), validate required fields + the `LMP = LMP_SMP + LMP_LOSS + LMP_CONGESTION` identity (`<= 0.01` tolerance), deduplicate on natural keys, and write idempotently into partitioned Iceberg tables (`local.silver.lwap`, `local.silver.stlp`, `local.silver.quarantine`) using `MERGE INTO`. Result: **1,152 valid LWAP rows**, **14,856 valid STLP rows**, and **0 Silver quarantine rows** (verified across 3 Iceberg snapshots with 0 duplicates).

2. **Problems Encountered & Fixes:**
   - **Boolean vs. String `F.when()` trap:** Tried combining `F.when(..., "error msg")` expressions with `|` and `~`, which fails because `F.when` returns a `String` column, not `Boolean`. **Fix:** Chained `.when().when().otherwise(None)` into a single `error_reason` column and filtered with `.isNull()` / `.isNotNull()`.
   - **PySpark string `+` trap:** Wrote `"lmp mismatch: " + lmp_diff`, which Spark evaluates as numeric addition (yielding `NULL`). **Fix:** Replaced with `F.concat(F.lit("lmp mismatch: "), F.round(lmp_diff, 4))`.
   - **Column mismatch before `MERGE INTO`:** Omitted `pricing_flag` from `clean_stlp`'s `.select()` even though `local.silver.stlp` DDL expected it (and Gold needs `'SEC'` cap flags). **Fix:** Added `pricing_flag` to `clean_stlp`.
   - **`spark.read(...)` vs. `spark.table(...)`:** Called `spark.read("local.bronze.lwap")` instead of `spark.table("local.bronze.lwap")`. **Fix:** Switched to `spark.table(...)`.

3. **Key Trade-Off / Lesson:**
   - **Kept `silver.lwap` and `silver.stlp` separate instead of joining in Silver:** `STLP` is at the nodal/resource grain (~1,238 rows per 5-min interval) while `LWAP` is at the regional grain (4 rows per interval). Joining them in Silver would fan out `LWAP` values hundreds of times; aggregating `STLP` first and joining in Gold keeps it a clean 1-to-1 join.
   - **Exact equi-join over range join:** Confirmed from raw data (`9:05 PM` Luzon `LMP = 7570.9597` matches `LWAP = 7570.9597`) that both tables already share the exact same 5-minute end `time_interval`, avoiding slow/buggy `BETWEEN` range joins.
   - **Hidden daily partitioning (`PARTITIONED BY (days(time_interval))`):** Avoids creating a manual `trade_date` column while still letting Iceberg prune partitions automatically on timestamp queries.

4. **AI Collaboration Note:**
   AI reviewed my `silver.py` and `main.py` before running (catching the `F.when` boolean/string mix-up, `+` vs `F.concat`, missing `pricing_flag`, and `spark.table` vs `spark.read`) and guided the Iceberg `MERGE INTO` + hidden partitioning pattern. I designed the unified per-column rejection-reason logic, wrote `silver.py` and `main.py`, and validated all Silver transformations in Docker.

---

## M4 — Gold Spark SQL, Reconciliation & Pipeline Health

1. **Step / Milestone:**
   Built `src/gold.py` using Spark SQL CTEs to filter `STLP` strictly to `LOAD` nodes (`SCHED_MW < 0`), compute the load-weighted average price (`calc_lwap`) and weighted `LMP_SMP` / `LMP_LOSS` / `LMP_CONGESTION` components per 5-minute interval and region, count `SEC` price-cap nodes, and join 1-to-1 against `local.silver.lwap`. Stored results idempotently in `local.gold.regional_prices` (36 rows: 12 intervals × 3 regions, 2 snapshots) and added `check_pipeline_health(spark)` for table & snapshot counts.

2. **Problems Encountered & Fixes:**
   - **Wrong filter & `.groupBy()` misuse:** Initial draft filtered `resource_name == "GENERATOR"` instead of `resource_type == "LOAD"` and tried calling `.join()` directly on a `GroupedData` object. **Fix:** Switched to a Spark SQL CTE that aggregates load nodes first, then joins on `(time_interval, region_name)`.
   - **DDL & `INSERT INTO ... VALUES` issues:** Initial draft missed `USING iceberg`, had a typo (`sec_cap_nodes as INT`), mismatched column names (`timestamp` vs `time_interval`, `s.total_load` vs `s.total_load_mw`), and used `INSERT INTO` (which breaks idempotency). **Fix:** Aligned all 11 columns, used `BIGINT` for counts, and switched to Iceberg `MERGE INTO`.
   - **Real-world grid finding:** `calc_lwap` matched IEMOP's official `LWAP` within **`0.0001` PHP/MWh** across all 36 rows (`0.0` exact delta in Luzon). Luzon averaged ~₱7,700/MWh with **100% of load nodes under Secondary Price Cap (`SEC`)**, while Visayas (~₱32,000/MWh) and Mindanao (₱17,269–₱31,577/MWh) had **0 `SEC` caps** and massive transmission congestion charges.

3. **Key Trade-Off / Lesson:**
   **Cut PostgreSQL + Docker Compose from the final runtime.** After verifying container-to-container Postgres networking in M1, I intentionally stopped before adding Postgres upsert boilerplate and Compose YAML so I only ship code I fully understand and can defend line-by-line in the interview. The single PySpark + Iceberg container exports pre-computed Gold JSON directly for GitHub Pages; in production, BI/Trino/Athena would query the Gold Iceberg tables directly (or sync to Postgres).

4. **AI Collaboration Note:**
   AI helped catch the `GroupedData` / column-name / `INSERT INTO` bugs, explained why mixing positive generator MW and negative load MW breaks the weighted average denominator, and wrote the concise JSON export helper. I authored `gold.py`, ran the Dockerized pipeline multiple times to verify Iceberg snapshot idempotency, and decided the scope cut to keep the project honest and explainable.

---

## M5 — Static JSON Export & GitHub Pages Showcase

1. **Step / Milestone:**
   Fixed `os.makedirs(out_dir, exist_ok=True)` in `src/network.py` so re-runs don't hit `FileExistsError`, exported `dashboard/data/regional_prices.json`, `dashboard/data/pipeline_health.json`, and `dashboard/build_log.json`, and built a lightweight static HTML + Chart.js dashboard (`dashboard/index.html`) ready for GitHub Pages.

2. **Problems Encountered & Fixes:**
   - **`os.makedirs(out_dir)` without `exist_ok=True`:** First run succeeded because `dashboard/data/` didn't exist yet; subsequent re-runs would fail on `FileExistsError`. **Fix:** Added `exist_ok=True`.
   - **Docker root ownership on bind mounts:** Because the Spark container runs as `USER root`, files written to `dashboard/data/` are owned by `root:root` on the host. Kept `build_log.json` in `dashboard/` (user-owned) alongside `index.html`.

3. **Key Trade-Off / Lesson:**
   Used static HTML + vanilla JS + Chart.js reading pre-computed JSON instead of React/Next.js or a live API server. For 36–864 aggregated rows, static hosting on GitHub Pages loads instantaneously, costs nothing, and has zero backend failure modes during a live interview screen share.

4. **AI Collaboration Note:**
   AI generated the Chart.js boilerplate and layout for `dashboard/index.html` and formatted `dashboard/build_log.json` from `docs/build_log.md`. I designed, built, debugged, and verified the entire PySpark + Iceberg ETL pipeline that produces the data shown on the site.

---

## Common Mistakes & Lessons Learned (Personal Review)

A quick reference of recurring habits caught and corrected during this build:

- **Docker & Python environments:**
  - Don't `pip freeze` across different Python minor versions (Fedora 3.13+ → Spark container 3.8), and always use `python -m pip` so bare `pip` never falls back to system Python.
  - Keep `data/` outside `src/` and mount it via `-v "$(pwd)/data:/app/data:Z"` so raw files and Iceberg warehouses aren't baked into Docker images.
  - Remember `COPY src/ .` copies *contents*, not the folder itself; match `CMD` to the container path (`main.py`, not `/src/main.py`).
- **PySpark & Spark SQL habits:**
  - `spark.table("catalog.db.table")` reads catalog tables (`spark.read` is a reader object, not a function).
  - Never use Python `+` to concatenate Spark columns with strings—always use `F.concat(...)`.
  - Chain `.when(...).when(...)` for string labels and filter on `.isNull()` / `.isNotNull()`; reserve `|` and `~` strictly for boolean columns.
  - Use `M/d/yyyy` (single `d`/`M`) instead of `dd`/`MM` when parsing unpadded dates.
  - Keep schema columns in `clean_*()` transformations strictly aligned with Iceberg `CREATE TABLE` DDL before running `MERGE INTO`.
  - Spark SQL uses `INSERT INTO` / `MERGE INTO` (there is no `UPSERT INTO` keyword), and `COUNT(*)` / `SUM(CASE ...)` return `BIGINT`, not `INT`.
  - Don't call `.join()` on `.groupBy()` (`GroupedData`); aggregate first (e.g., inside a SQL CTE), then join at the same grain.
  - Always pass `exist_ok=True` to `os.makedirs()` so repeated runs stay idempotent.
