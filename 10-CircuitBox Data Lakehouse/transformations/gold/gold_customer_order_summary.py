from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_customer_order_summary",
    comment="Per-customer order summary with the latest address: total orders, items ordered and order amount",
    table_properties={"quality": "gold"},
)
def gold_customer_order_summary():
    customers = spark.read.table("silver_customers")
    current_addresses = (
        spark.read.table("silver_addresses").where(F.col("__END_AT").isNull())
    )
    order_items = spark.read.table("silver_orders")

    return (
        customers
        .join(current_addresses, "customer_id")
        .join(order_items, "customer_id")
        .groupBy(
            "customer_id",
            "customer_name",
            "date_of_birth",
            "telephone",
            "email",
            "address_line_1",
            "city",
            "state",
            "postcode",
        )
        .agg(
            F.count_distinct("order_id").alias("total_orders"),
            F.sum("item_quantity").alias("total_items_ordered"),
            F.sum(F.col("item_quantity") * F.col("item_price")).alias("total_order_amount"),
        )
    )
