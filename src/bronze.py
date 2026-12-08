from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import *
from schemas import LWAP_BRONZE_SCHEMA, STLP_BRONZE_SCHEMA


def ingest_csv(spark: SparkSession, csv_path : str, schema: StructType) -> DataFrame:
    raw_lwap = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .csv(csv_path)
        .withColumn("_source_file", F.input_file_name())
        .cache()
    )

    return raw_lwap


def split_bronze_quarantine(raw_df: DataFrame, dataset_name: str):
    is_corrupt = F.col("_corrupt_record").isNotNull()

    valid_df = (
        raw_df.filter(~is_corrupt)
        .drop("_trailing", "_corrupt_record")
        .withColumn("ingested_at", F.current_timestamp())
    )

    # Bad rows: keep the raw broken text + where/when it came from
    quarantine_df = (
        raw_df
        .filter(is_corrupt)
        .select(
            F.lit(dataset_name).alias("dataset_name"),
            F.col("_source_file").alias("source_file"),
            F.col("_corrupt_record").alias("raw_record"),
            F.lit("CORRUPT_OR_EOF_RECORD").alias("quarantine_reason"),
        ).withColumn("ingested_at", F.current_timestamp())
    )

    return valid_df, quarantine_df


def write_bronze_tables(
    spark: SparkSession,
    bronze_lwap_df: DataFrame,
    bronze_stlp_df: DataFrame,
    lwap_quarantine_df: DataFrame,
    stlp_quarantine_df: DataFrame):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bronze")

    bronze_lwap_df.writeTo("local.bronze.lwap").using("iceberg").createOrReplace()
    print("Successfully saved bronze.lwap")
    bronze_stlp_df.writeTo("local.bronze.stlp").using("iceberg").createOrReplace()
    print("Successfully saved bronze.stlp")

    bronze_quarantine_df = lwap_quarantine_df.unionByName(stlp_quarantine_df)
    bronze_quarantine_df.writeTo("local.bronze.quarantine").using("iceberg").createOrReplace()
