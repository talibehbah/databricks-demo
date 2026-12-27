from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="silver_orders",
    comment="Orders with the items array exploded into one row per item",
    table_properties={"quality": "silver"},
)
def silver_orders():
    return (
        spark.readStream.table("silver_orders_clean")
        .select(
            "order_id",
            "customer_id",
            "order_timestamp",
            "payment_method",
            "order_status",
            F.explode("items").alias("item"),
        )
        .select(
            "order_id",
            "customer_id",
            "order_timestamp",
            "payment_method",
            "order_status",
            F.col("item.item_id").alias("item_id"),
            F.col("item.name").alias("item_name"),
            F.col("item.price").alias("item_price"),
            F.col("item.quantity").alias("item_quantity"),
            F.col("item.category").alias("item_category"),
        )
    )
