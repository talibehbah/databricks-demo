from pyspark import pipelines as dp


dp.create_streaming_table(
    name="silver_addresses",
    comment="SCD Type 2 addresses data (full change history per customer)",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="silver_addresses",
    source="silver_addresses_clean",
    keys=["customer_id"],
    sequence_by="created_date",
    stored_as_scd_type=2,
)
