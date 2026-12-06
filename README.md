

# Agent Context: Luzon WESM Price Pipeline & Showcase
* Datasets exported from the IEMOP's website (https://www.iemop.ph/the-market/market-data/)

## 1\. Mission & Real Goal (Read First)

* **Real Goal:** Build a clean, working data engineering project to **showcase in a Hiring Manager interview** for the **Meralco I@M Internship Program (ICTT — Meralco Data Platform / OPTIC)** in a few days.  
* **Secondary Goal:** Learn and retain hands-on fundamentals in **PySpark, Spark SQL, Apache Iceberg, Data Quality/Quarantine (DLQ), Idempotency, PostgreSQL, and Docker**—not just produce code.  
* **Core Rule:** **Speed \+ clarity \+ real understanding beat complexity.** If a feature doesn't help me learn a core concept or make the interview walkthrough stronger, cut it.

\---

## 2\. Candidate Profile & Agent Teaching Rules

### Candidate Background

* 4th-year BS Computer Engineering student (PLM), Backend AI Engineer Intern, DataCamp Data Engineer Associate Certified.  
* **Already comfortable with:** Python, SQL, Pandas, AWS Glue, Airflow, BigQuery, PostgreSQL, Node.js/Express, Docker, Fedora Linux (upstream of RHEL).  
* **Gaps this project closes:** Explicit PySpark & Spark SQL, Apache Iceberg internals, Data Quality / Quarantine (DLQ) & Idempotency, and packaging an end-to-end data pipeline in Docker.

### How the Agent Must Work With Me

1. **Teach, don't autopilot:** Treat me as an intermediate candidate—skip beginner tutorials, explain architectural trade-offs and *why* a pattern matters before writing code.  
2. **No black-box dumps:** Build one small milestone at a time. Walk through key lines (Spark transformations, SQL window functions, Iceberg configs) so I can defend every decision in an interview.  
3. **Plain English only:** Avoid buzzwords and AI-sounding fluff. Use simple, direct language while keeping the exact technical terms I need to know.  
4. **Enforce scope discipline:** Push back immediately if I (or you) try to add extra tools, unnecessary abstractions, or polish that slows down delivery.  
5. **Mini Interview Checks:** At the end of each milestone, ask me 1–2 quick Hiring Manager-style questions about what we just built to verify I can explain it out loud.  
6. **Log every real snag:** Never silently fix a bug or data quirk—record it in the Build Log (see Section 7).

\---

## 3\. Project Overview (In Plain Terms)

A Dockerized ETL pipeline built on **1 full day of real IEMOP WESM data** (using the same full PySpark \+ Iceberg \+ PostgreSQL \+ Docker stack so the architecture mirrors production and scales without rewriting) that compares individual nodal settlement prices (**`STLP`**) against regional average consumer prices (**`LWAP - Final`**), breaks down what drives electricity costs, and publishes the results \+ engineering proofs to a **static GitHub Pages website** on brianjardiel.com.

### End-to-End Data Flow

1. **Ingest & Profile (Python \+ Pandas):** Load raw `STLP` and `LWAP` CSVs from a local mounted folder and log raw counts, nulls, and format quirks.  
2. **Bronze \+ Quarantine (PySpark \+ Iceberg):** Drop trailing unnamed columns (Unnamed: 9 in STLP, Unnamed: 5 in LWAP) and read CSVs with explicit `StructType` schemas (keeping raw date/time columns as strings, `PERMISSIVE` mode \+ `_corrupt_record`). Route unparseable/broken rows (including the EOF last row with null values) to a `bronze_quarantine` table with the failure reason instead of crashing; save good rows to Iceberg Bronze tables.  
3. **Silver (PySpark \+ Iceberg):** Fix missing time values in LWAP RUN\_TIME and midnight timestamps missing `12:00:00 AM`, align STLP TIME\_INTERVAL (end of a 5-minute range) with LWAP TIME\_INTERVAL/RUN\_TIME, standardize region names (`CLUZ` → `LUZON`, `CVIS` → `VISAYAS`, `CMIN` → `MINDANAO`), label `STLP` resources (`LOAD`, `GENERATOR`, `ZERO`), route unfixable nulls or failed business rules to silver\_quarantine, remove exact duplicates, join STLP and LWAP on aligned time \+ region, and write idempotently using Iceberg `MERGE INTO`.  
4. **Gold (Spark SQL \+ Iceberg):**  
   1. Filter `STLP` to load nodes (`SCHED_MW < 0`), compute the load-weighted average price per 5-minute interval and region, and compare it side-by-side against official `LWAP`.  
   2. Break down each interval's price into **base energy (`LMP_SMP`)**, **wire losses (`LMP_LOSS`)**, and **grid congestion (`LMP_CONGESTION`)**.  
   3. Flag unusual price spikes using SQL rolling averages (window functions) and count how often the **Secondary Price Cap (`PRICING_FLAG = 'SEC'`)** triggered.  
   4. Output a pipeline health summary (rows loaded, rows quarantined, duplicates removed, idempotency check).  
5. **Outputs:**  
   1. **PostgreSQL (Docker):** Load Gold tables via safe upserts (`INSERT ... ON CONFLICT DO UPDATE`) for ad-hoc SQL queries.  
   2. **GitHub Pages (Static Site):** Export small pre-computed JSON files from Gold tables \+ the Build Log to render interactive charts and engineering proof cards on brianjardiel.com.

\---

## 4\. Exact Datasets & Known Data Quirks

### Dataset 1: STLP (IEMOP — Prices Used in Settlement)

* **Columns:** `TIME_INTERVAL`, `REGION_NAME`, `RESOURCE_NAME`, `PRICING_FLAG`, `LMP`, `SCHED_MW`, `LMP_SMP`, `LMP_LOSS`, `LMP_CONGESTION`  
* **Identity:** `LMP = LMP_SMP + LMP_LOSS + LMP_CONGESTION`  
* **Resource convention:** Load nodes have `SCHED_MW < 0` (e.g., `01AEC_L01`); generators have `SCHED_MW > 0` (e.g., `01ANDA_G01`); substations/inactive units have `SCHED_MW = 0`.  
* **Region codes:** `LUZON`, `VISAYAS`, `MINDANAO`.

### Dataset 2: LWAP (IEMOP — Load Weighted Average Prices, Final)

* **Columns:** `RUN_TIME`, `MKT_TYPE`, `TIME_INTERVAL`, `REGION_NAME`, `LWAP`  
* **Region codes:** `CLUZ`, `CVIS`, `CMIN`, `SYSTEM` (must map `CLUZ` → `LUZON`, `CVIS` → `VISAYAS`, `CMIN` → `MINDANAO`, and separate `SYSTEM`).

### Known Real-World Quirks to Handle

* LWAP RUN\_TIME and midnight timestamps sometimes drop `12:00:00 AM` (appearing as `11/25/2026` instead of `11/25/2026 12:00:00 AM`).  
* Raw files may sort timestamps alphabetically as strings (`1:00 AM`, `1:00 PM`, `1:05 AM`).  
* `STLP` vs. `LWAP` weighted averages may have small deltas (scheduled MW vs. metered load)—track and explain this gap rather than hiding it.  
* Both datasets have an EOF last row whose other columns have null values (route to bronze\_quarantine).  
* Both datasets have an extra trailing unnamed column (Unnamed: 9 in STLP, Unnamed: 5 in LWAP) that must be dropped.  
* STLP TIME\_INTERVAL is the end of a 5-minute interval (a range), which is not the same as LWAP RUN\_TIME (a time point) — align both on the same 5-minute window before joining.

\---

## 5\. Tech Stack & Strict Scope Guardrails

### In Scope

* **Python & Pandas:** Raw file profiling and data-quirk inspection.  
* **Apache Spark (PySpark & Spark SQL):** Bronze/Silver/Gold ETL, schema checks, quarantine routing, window functions.  
* **Apache Iceberg:** Local Hadoop catalog over Parquet (ACID `MERGE`, hidden partitioning, schema evolution, snapshot rollback).  
* **PostgreSQL:** Dockerized Gold serving layer with idempotent upserts.  
* **Docker (docker run) \+ Bash (run.sh):** Two simple containers (PySpark \+ PostgreSQL) on a shared Docker network wrapped in run.sh.  
* **GitHub Pages (Static HTML/JS \+ Chart.js or ECharts):** Lightweight showcase page reading exported Gold JSON files.

### Out of Scope (Do NOT Build)

* No Docker Compose, local Apache Airflow, Kafka, NiFi, or full Hadoop/HDFS clusters (keep those conceptual for interview Q\&A).  
* No live backend API (Express/FastAPI), no cloud-hosted database, no auth, no heavy React/Next.js frontend boilerplate.  
* No multi-day or multi-month scraping—cap data at **1 full day (optional: 2 days)** so iteration stays fast while keeping the full PySpark \+ Iceberg \+ PostgreSQL \+ Docker stack.  
* No chasing pixel-perfect CSS at the expense of Spark, Iceberg, or verbal interview prep.

\---

## 6\. Milestone Build Plan

* **M1 — Environment & Data Check:** Set up a Docker network with two simple docker run containers (PySpark \+ Iceberg JAR and PostgreSQL) and run Pandas profiling on raw `STLP` & `LWAP` CSVs.  
* **M2 — Bronze & Quarantine (DLQ):** Drop unnamed trailing columns, implement explicit `StructType` reads, route unparseable/EOF rows to `bronze_quarantine`, and write valid rows to Iceberg Bronze tables.  
* **M3 — Silver Cleaning & Idempotency:** Fix missing timestamps, align TIME\_INTERVAL vs. RUN\_TIME, normalize regions, classify resources, route unfixable rows to silver\_quarantine, deduplicate, join STLP \+ LWAP, and run Iceberg `MERGE INTO` twice to prove 0 duplicates.  
* **M4 — Gold Spark SQL & PostgreSQL Serving:** Compute load-weighted `STLP` vs. official `LWAP`, break down `SMP`/`LOSS`/`CONGESTION`, flag spikes & `SEC` caps, run a quick Iceberg schema-evolution and rollback test, and upsert into PostgreSQL.  
* **M5 — Static JSON Export & GitHub Pages Showcase:** Export Gold JSONs \+ Build Log JSON, wire up the static dashboard (charts \+ pipeline stats \+ build log), and deploy to GitHub Pages.

\---

## 7\. Mandatory Documentation: Build Log & AI Transparency

Because the real goal is an **interview showcase**, documenting *how* the project was built is a first-class deliverable—not an afterthought.

### Development Rule

After every milestone (M1–M5), update **`docs/build_log.md`** (and export a compact **`site/data/build_log.json`**) with 4 concise entries:

1. **Step / Milestone:** What was built and why.  
2. **Problem Encountered & Fix:** Actual bugs, data quirks, Docker/Spark errors, and how we solved them.  
3. **Key Trade-Off / Lesson:** One engineering trade-off I can explain in the interview.  
4. **AI Collaboration Note:** Explicitly note where AI helped (e.g., scaffolding Docker/Iceberg configs, drafting Chart.js boilerplate) vs. what I drove (dataset inspection, schema/join verification, debugging, architectural decisions).

### Website Output Requirement

Include a dedicated **"How I Built This (Steps, Bugs & AI Usage)"** section on the GitHub Pages site fed by `build_log.json`. This lets an interviewer see honest, real-world engineering judgment instead of a mysterious finished repo.  
\---

## 8\. Definition of Done (Interview Readiness)

* `run.sh` executes the full pipeline in Docker from raw CSVs to Iceberg, PostgreSQL, and exported JSONs—and running it twice produces **0 duplicate rows**.  
* Live GitHub Pages URL on brianjardiel.com loads fast with:  
  * Chart 1: Official `LWAP` vs. calculated `STLP` load average.  
  * Chart 2: Price breakdown (`LMP_SMP`, `LMP_LOSS`, `LMP_CONGESTION`) \+ `SEC` cap highlights.  
  * Pipeline Health & Proof cards: Quarantine counts, Iceberg rollback/schema-evolution log.  
  * Build Log & AI Transparency timeline.  
* I can deliver a crisp **3-minute walkthrough** of the architecture, real bugs hit, and trade-offs without reading notes.
