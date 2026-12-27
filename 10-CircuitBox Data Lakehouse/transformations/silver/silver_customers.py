from pyspark import pipelines as dp


dp.create_streaming_table(
    name="silver_customers",
    comment="SCD Type 1 customers data (latest record per customer)",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="silver_customers",
    source="silver_customers_clean",
    keys=["customer_id"],
    sequence_by="created_date",
    stored_as_scd_type=1,
)
