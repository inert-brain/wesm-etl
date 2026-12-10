from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import *

# Filter (SCHED_MW > 0) -> select GENERATORS only
# JOIN on time_interval and region


def create_gold_table(spark: SparkSession):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.gold")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS local.gold.regional_prices(
                timestamp TIMESTAMP,
                region_name STRING,
                official_lwap DOUBLE,
                calc_lwap DOUBLE,
                price_delta DOUBLE,
                calc_lwap DOUBLE,
                weighted_smp DOUBLE,
                weighted_loss DOUBLE,
                weighted_congestion DOUBLE,
                total_load_mw DOUBLE,
                load_node_count BIGINT
                sec_cap_nodes BIGINT,
        ) USING iceberg
        PARTITIONED BY (days(time_interval))
        """)

def put_to_gold(spark:SparkSession, regional_prices: DataFrame):
    create_gold_table(spark)
    regional_prices.createOrReplaceTempView("incoming_regional_prices")
    spark.sql("""
        MERGE INTO local.gold.regional_prices t
        USING incoming_regional_prices s
        ON t.time_interval = s.time_interval
            AND t.region_name = s.region_name
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """)


def build_regional_prices(spark: SparkSession) -> DataFrame:
    return spark.sql("""
        WITH stlp_load_agg AS(
            SELECT
                time_interval,
                region_name,
                COUNT(*) AS load_node_count,
                SUM(ABS(sched_mw)) AS total_load_mw,
                SUM(lmp * ABS(sched_mw)) / SUM(ABS(sched_mw)) AS calc_lwap,
                SUM(lmp_smp * ABS(sched_mw)) / SUM(ABS(sched_mw)) AS weighted_smp,
                SUM(lmp_loss * ABS(sched_mw)) / SUM(ABS(sched_mw)) AS weighted_loss,
                SUM(lmp_congestion * ABS(sched_mw)) / SUM(ABS(sched_mw)) AS weighted_congestion,
                SUM(CASE WHEN pricing_flag = 'SEC' THEN 1 ELSE 0 END) AS sec_cap_nodes
            FROM local.silver.stlp
            WHERE resource_type = 'LOAD'
            GROUP BY time_interval, region_name
        )
        SELECT
            s.time_interval,
            s.region_name,
            ROUND(s.calc_lwap, 4) AS calc_lwap,
            ROUND(s.calc_lwap - l.lwap, 4) AS price_delta,
            ROUND(s.weighted_smp, 4) AS weighted_smp,
            ROUND(s.weighted_loss, 4) AS weighted_loss,
            ROUND(s.weighted_congestion, 4) AS weighted_congestion,
            s.total_load,
            s.load_node_count,
            s.sec_cap_nodes
        FROM stlp_load_agg s
        LEFT JOIN local.silver.lwap l
            ON s.time_interval = l.time_interval
            AND s.region_name = l.region_name
        ORDER BY s.region_name, s.time_interval
        """)
