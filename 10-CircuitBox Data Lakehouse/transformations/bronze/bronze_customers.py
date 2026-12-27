from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_customers",
    comment="Raw customers data ingested from the source system operational data",
    table_properties={"quality": "bronze"},
)
def bronze_customers():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/circuitbox/landing/operational_data/customers/")
        .select(
            "*",
            F.col("_metadata.file_path").alias("input_file_path"),
            F.current_timestamp().alias("ingestion_timestamp"),
        )
    )
