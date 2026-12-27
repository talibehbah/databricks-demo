from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="silver_customers_clean",
    comment="Cleaned customers data",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_name", "customer_name IS NOT NULL")
@dp.expect("valid_telephone", "LENGTH(telephone) >= 10")
@dp.expect("valid_email", "email IS NOT NULL")
@dp.expect("valid_date_of_birth", "date_of_birth >= '1920-01-01'")
def silver_customers_clean():
    return (
        spark.readStream.table("bronze_customers")
        .select(
            "customer_id",
            "customer_name",
            F.col("date_of_birth").cast("date").alias("date_of_birth"),
            "telephone",
            "email",
            F.col("created_date").cast("date").alias("created_date"),
        )
    )
