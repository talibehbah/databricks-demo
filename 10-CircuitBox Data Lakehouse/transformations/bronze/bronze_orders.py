from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_orders",
    comment="Raw orders data ingested from the source system operational data",
    table_properties={"quality": "bronze"},
)
def bronze_orders():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/circuitbox/landing/operational_data/orders/")
        .select(
            "*",
            F.col("_metadata.file_path").alias("input_file_path"),
            F.current_timestamp().alias("ingestion_timestamp"),
        )
    )
