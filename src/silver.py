from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import *


def parse_timestamp(col_name: str):
    trimmed = F.trim(F.col(col_name))
    return F.coalesce(
        F.to_timestamp(trimmed, "M/d/yyyy h:mm:ss a"),
        F.to_timestamp(trimmed, "M/d/yyyy")
    )

def clean_lwap(bronze_lwap_df: DataFrame):
    region_col = F.upper(F.trim(F.col("REGION_NAME")))

    mapped_region = (
        F.when(region_col == "CLUZ", "LUZON")
         .when(region_col == "CVIS", "VISAYAS")
         .when(region_col == "CMIN", "MINDANAO")
         .when(region_col == "SYSTEM", "SYSTEM")
         .otherwise(F.lit(None))
    )

    parsed_df = (
        bronze_lwap_df.select(
            parse_timestamp("RUN_TIME").alias("run_time"),
            F.trim(F.col("MKT_TYPE")).alias("mkt_type"),
            parse_timestamp("TIME_INTERVAL").alias("time_interval"),
            mapped_region.alias("region_name"),
            F.col("LWAP").alias("lwap"),
            F.col("_source_file").alias("source_file"),
            F.col("ingested_at")
        ).cache()
    )

    missing_record = (
        F.when(F.col("run_time").isNull(), "run_time is null")
        .when(F.col("time_interval").isNull(), "time_interval is null")
        .when(F.col("region_name").isNull(), "region_name is null")
        .when(F.col("lwap").isNull(), "lwap is null")
        .otherwise(F.lit(None))
    )

    valid_df = parsed_df.filter(missing_record.isNull()).drop_duplicates(["time_interval", "region_name"])

    quarantine_df = (
        parsed_df.filter(missing_record.isNotNull())
        .select(
            F.lit("SILVER_LWAP").alias("dataset_name"),
            F.col("source_file"),
            F.to_json(F.struct(("*"))).alias("raw_record"),
            missing_record.alias("quarantine_reason"),
            F.current_timestamp().alias("quarantined_at"),
        )
    )

    return valid_df, quarantine_df



def clean_stlp(bronze_stlp_df: DataFrame):
    valid_regions = ["LUZON", "VISAYAS", "MINDANAO"]
    region_col = F.upper(F.trim(F.col("REGION_NAME")))

    resource_type = (
        F.when(F.col("SCHED_MW") < 0, "LOAD")
        .when(F.col("SCHED_MW") > 0, "GENERATOR")
        .when(F.col("SCHED_MW") == 0, "ZERO")
        .otherwise(F.lit(None))
    )

    parsed_df = (
        bronze_stlp_df.select(
            parse_timestamp("TIME_INTERVAL").alias("time_interval"),
            F.when(region_col.isin(valid_regions), region_col).alias("region_name"),
            F.trim(F.col("RESOURCE_NAME")).alias("resource_name"),
            F.upper(F.trim(F.col("PRICING_FLAG"))).alias("pricing_flag"),
            resource_type.alias("resource_type"),
            F.col("LMP").alias("lmp"),
            F.col("SCHED_MW").alias("sched_mw"),
            F.col("LMP_SMP").alias("lmp_smp"),
            F.col("LMP_LOSS").alias("lmp_loss"),
            F.col("LMP_CONGESTION").alias("lmp_congestion"),
            F.col("_source_file").alias("source_file"),
            F.col("ingested_at"),
        ).cache()
    )

    missing_record = (
        F.when(F.col("time_interval").isNull() , "time_interval is null")
        .when(F.col("region_name").isNull() , "region_name is null")
        .when(F.col("resource_name").isNull() , "resource_name is null")
        .when(F.col("lmp").isNull() , "lmp is null")
        .when(F.col("sched_mw").isNull() , "sched_mw is null")
        .otherwise(F.lit(None))
    )

    lmp_diff = F.abs(
        F.col("lmp") - (F.col("lmp_smp") + F.col("lmp_loss") + F.col("lmp_congestion"))
    )

    rejection_reason = (
        F.when(missing_record.isNotNull(), missing_record)
        .when(lmp_diff > 0.01, F.concat(F.lit("lmp mismatch: "), F.round(lmp_diff,4)))
        .otherwise(F.lit(None))
    )

    valid_df = (
        parsed_df.filter(rejection_reason.isNull())
        .dropDuplicates(["time_interval", "region_name", "resource_name"])
    )

    quarantine_df = (
        parsed_df
        .filter(rejection_reason.isNotNull())
        .select(
            F.lit("SILVER_STLP").alias("dataset_name"),
            F.col("source_file"),
            F.to_json(F.struct("*")).alias("raw_record"),
            rejection_reason.alias("quarantine_reason"),
            F.current_timestamp().alias("quarantined_at"),
        )
    )

    return valid_df, quarantine_df


def write_silver_tables(
    spark: SparkSession,
    silver_lwap_df: DataFrame,
    silver_stlp_df: DataFrame,):
        spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")

        spark.sql("""
                CREATE TABLE IF NOT EXISTS local.silver.lwap(
                    run_time TIMESTAMP,
                    mkt_type STRING,
                    time_interval TIMESTAMP,
                    region_name STRING,
                    lwap DOUBLE,
                    source_file STRING,
                    ingested_at TIMESTAMP
                )
                USING iceberg
                PARTITIONED BY (days(time_interval))
            """)

        spark.sql("""
            CREATE TABLE IF NOT EXISTS local.silver.stlp (
                time_interval TIMESTAMP,
                region_name STRING,
                resource_name STRING,
                pricing_flag STRING,
                resource_type STRING,
                lmp DOUBLE,
                sched_mw DOUBLE,
                lmp_smp DOUBLE,
                lmp_loss DOUBLE,
                lmp_congestion DOUBLE,
                source_file STRING,
                ingested_at TIMESTAMP
            )
            USING iceberg
            PARTITIONED BY (days(time_interval))
        """)

        silver_lwap_df.createOrReplaceTempView("incoming_lwap")
        silver_stlp_df.createOrReplaceTempView("incoming_stlp")

        spark.sql("""
            MERGE INTO local.silver.lwap t
            USING incoming_lwap s
            ON t.time_interval = s.time_interval
                AND t.region_name = s.region_name
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """)

        spark.sql("""
            MERGE INTO local.silver.stlp t
            USING incoming_stlp s
            ON t.time_interval = s.time_interval
                AND t.region_name = s.region_name
                AND t.resource_name = s.resource_name
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""")



def write_silver_quarantine(spark: SparkSession, lwap_quarantine_df: DataFrame, stlp_quarantine_df: DataFrame):
    silver_quarantine = lwap_quarantine_df.unionByName(stlp_quarantine_df)
    silver_quarantine.writeTo("local.silver.quarantine").using("iceberg").createOrReplace()
