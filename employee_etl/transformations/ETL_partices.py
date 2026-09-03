from pyspark import pipelines as dp
from pyspark.sql.functions import col, concat, lit


# ============================================================
# BRONZE
# ============================================================

@dp.table(
    name="bronze_customers"
)
def bronze_customers():

    customers = spark.read.table(
        "demo_catalog.sqlserver_poc_schema.customers"
    )

    batch_customers = spark.read.table(
        "demo_catalog.sqlserver_poc_schema.batch_customers"
    )

    return customers.unionByName(batch_customers)


# ============================================================
# SILVER
# ============================================================

@dp.table(
    name="silver_customers"
)
def silver_customers():

    df = spark.read.table(
        "bronze_customers"
    )

    return df.filter(
        col("age") >= 30
    )


# ============================================================
# GOLD
# ============================================================

@dp.table(
    name="gold_customers"
)
def gold_customers():

    df = spark.read.table(
        "silver_customers"
    )

    return df.withColumn(
        "customer_label",
        concat(
            col("customer_name"),
            lit(" - "),
            col("city")
        )
    )