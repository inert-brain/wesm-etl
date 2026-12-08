from pyspark.sql.types import *

LWAP_BRONZE_SCHEMA = StructType([
    StructField("RUN_TIME", StringType(), True),
    StructField("MKT_TYPE", StringType(), True),
    StructField("TIME_INTERVAL", StringType(), True),
    StructField("REGION_NAME", StringType(), True),
    StructField("LWAP", DoubleType(), True),
    StructField("_trailing", StringType(), True),   # trailing commas
    StructField("_corrupt_record", StringType(), True),
])

STLP_BRONZE_SCHEMA = StructType([
    StructField("TIME_INTERVAL", StringType(), True),
    StructField("REGION_NAME", StringType(), True),
    StructField("RESOURCE_NAME", StringType(), True),
    StructField("PRICING_FLAG", StringType(), True),
    StructField("LMP", DoubleType(), True),
    StructField("SCHED_MW", DoubleType(), True),
    StructField("LMP_SMP", DoubleType(), True),
    StructField("LMP_LOSS", DoubleType(), True),
    StructField("LMP_CONGESTION", DoubleType(), True),
    StructField("_trailing", StringType(), True),   # trailing commas
    StructField("_corrupt_record", StringType(), True),
])
