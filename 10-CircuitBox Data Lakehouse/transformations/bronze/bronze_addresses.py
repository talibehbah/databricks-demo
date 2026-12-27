from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_addresses",
    comment="Raw addresses data ingested from the source system operational data",
    table_properties={"quality": "bronze"},
)
def bronze_addresses():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/circuitbox/landing/operational_data/addresses/")
        .select(
            "*",
            F.col("_metadata.file_path").alias("input_file_path"),
            F.current_timestamp().alias("ingestion_timestamp"),
        )
    )
