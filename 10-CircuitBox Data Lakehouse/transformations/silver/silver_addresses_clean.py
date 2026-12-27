from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="silver_addresses_clean",
    comment="Cleaned addresses data",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_address", "address_line_1 IS NOT NULL")
@dp.expect("valid_postcode", "LENGTH(postcode) = 5")
def silver_addresses_clean():
    return (
        spark.readStream.table("bronze_addresses")
        .select(
            "customer_id",
            "address_line_1",
            "city",
            "state",
            "postcode",
            F.col("created_date").cast("date").alias("created_date"),
        )
    )
