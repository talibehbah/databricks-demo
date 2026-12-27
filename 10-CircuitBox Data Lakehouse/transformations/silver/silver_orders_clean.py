from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="silver_orders_clean",
    comment="Cleaned orders data",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_fail("valid_order_id", "order_id IS NOT NULL")
@dp.expect("valid_order_status", "order_status IN ('Pending', 'Shipped', 'Cancelled', 'Completed')")
@dp.expect("valid_payment_method", "payment_method IN ('Credit Card', 'Bank Transfer', 'PayPal')")
def silver_orders_clean():
    return (
        spark.readStream.table("bronze_orders")
        .select(
            "order_id",
            "customer_id",
            F.col("order_timestamp").cast("timestamp").alias("order_timestamp"),
            "payment_method",
            "items",
            "order_status",
        )
    )
