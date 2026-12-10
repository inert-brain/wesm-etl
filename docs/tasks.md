
Up Next: M3 — Silver Cleaning, Silver Quarantine & Idempotent MERGE INTO
Before writing silver.py, here is the exact blueprint and the why behind each step:
Read from Iceberg Bronze (spark.table("local.bronze.lwap") & local.bronze.stlp) — never re-read raw CSVs in Silver. Each medallion layer only reads from the layer right below it.
Fix timestamps with F.coalesce (handles the midnight quirk):
F.coalesce(
    F.to_timestamp(col, "M/d/yyyy h:mm:ss a"),
    F.to_timestamp(col, "M/d/yyyy"),
)
Try full 12-hour timestamp first; if it fails (like 11/25/2026 or 11/26/2026), fall back to date-only (which Spark parses as 00:00:00).
Verify time alignment before joining (STLP vs LWAP):
Looking at your raw CSVs: LWAP’s RUN_TIME is the start of the 5-min window (11:55:00 PM) and LWAP’s TIME_INTERVAL is the end (12:00:00 AM / 11/26/2026)—matching STLP’s TIME_INTERVAL (also the end of the 5-min window).
So both tables align cleanly on time_interval (end of the 5-minute window), and we can explicitly store both interval_start (RUN_TIME) and interval_end (TIME_INTERVAL) in Silver.
Standardize & enrich:
LWAP regions: map CLUZ → LUZON, CVIS → VISAYAS, CMIN → MINDANAO, keep SYSTEM intact (separate it during the regional join since STLP has no SYSTEM rows).
STLP resource type: SCHED_MW < 0 → LOAD, SCHED_MW > 0 → GENERATOR, SCHED_MW == 0 → ZERO.
Split Silver Quarantine (local.silver.quarantine):
Route rows that fail business/domain rules:
Null timestamps, null prices, or unknown region codes.
Broken STLP accounting identity: abs(LMP - (LMP_SMP + LMP_LOSS + LMP_CONGESTION)) > 0.01 (using a 0.01 tolerance because of DoubleType floating-point math).
Deduplicate + Idempotent Iceberg MERGE INTO:
Deduplicate incoming batch on the natural key:
silver.lwap: (time_interval, region_name)
silver.stlp: (time_interval, region_name, resource_name)
Create Iceberg Silver tables with hidden partitioning (PARTITIONED BY (days(time_interval)))—a huge Iceberg talking point for interviews.
Write via MERGE INTO (WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *) instead of createOrReplace() or .append().
Run the pipeline twice and confirm row counts stay identical (0 duplicates).
