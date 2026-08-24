# Databricks notebook source
from pyspark.sql.functions import (
    col,
    count,
    sum,
    avg,
    round,
    when
)

orders_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.orders"
)

users_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.users"
)

print("Orders:", orders_silver.count())
print("Users:", users_silver.count())

# COMMAND ----------

customer_orders = (
    orders_silver
    .groupBy("user_id")
    .agg(
        count("order_id").alias("total_orders"),

        sum("is_successful_order").alias("successful_orders"),

        sum(
            when(
                col("order_status") == "cancelled",
                1
            ).otherwise(0)
        ).alias("cancelled_orders"),

        sum(
            when(
                col("order_status") == "refunded",
                1
            ).otherwise(0)
        ).alias("refunded_orders"),

        sum("sales_qty").alias("total_items_purchased"),

        sum("sales_amount").alias("total_sales_amount"),

        sum("net_sales_amount").alias("total_net_sales"),

        sum("discount").alias("total_discount"),

        round(
            avg("sales_amount"),
            2
        ).alias("average_order_value"),

        round(
            avg("delivery_time_min"),
            2
        ).alias("average_delivery_time"),

        round(
            avg("customer_rating"),
            2
        ).alias("average_customer_rating")
    )
)

print(
    "Customers with orders:",
    customer_orders.count()
)

display(
    customer_orders
    .orderBy(col("total_sales_amount").desc())
    .limit(20)
)

# COMMAND ----------

customer_analytics = (
    users_silver.alias("u")
    .join(
        customer_orders.alias("o"),
        col("u.user_id") == col("o.user_id"),
        "left"
    )
    .select(
        col("u.user_id"),
        col("u.name"),
        col("u.gender"),
        col("u.age"),
        col("u.marital_status"),
        col("u.occupation"),
        col("u.monthly_income"),
        col("u.educational_qualifications"),
        col("u.family_size"),

        col("o.total_orders"),
        col("o.successful_orders"),
        col("o.cancelled_orders"),
        col("o.refunded_orders"),
        col("o.total_items_purchased"),
        col("o.total_sales_amount"),
        col("o.total_net_sales"),
        col("o.total_discount"),
        col("o.average_order_value"),
        col("o.average_delivery_time"),
        col("o.average_customer_rating")
    )
)

print(
    "Customer analytics rows:",
    customer_analytics.count()
)

display(customer_analytics.limit(20))

# COMMAND ----------

customer_analytics = (
    customer_analytics
    .withColumn(
        "success_rate_pct",
        round(
            when(
                col("total_orders") > 0,
                col("successful_orders") / col("total_orders") * 100
            ),
            2
        )
    )
)

display(
    customer_analytics.limit(20)
)

# COMMAND ----------

print(
    "Gold customer rows:",
    customer_analytics.count()
)

print(
    "Distinct user IDs:",
    customer_analytics
        .select("user_id")
        .distinct()
        .count()
)

# COMMAND ----------

customer_analytics.select(
    "total_orders",
    "successful_orders",
    "total_sales_amount",
    "average_order_value",
    "success_rate_pct"
).summary().show()


# COMMAND ----------

gold_customer_path = "abfss://gold@zomatodlakekarthik.dfs.core.windows.net/customer_analytics"

(
    customer_analytics.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_customer_path)
)

print("Gold Customer Analytics written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_gold.customer_analytics
    USING DELTA
    LOCATION 'abfss://gold@zomatodlakekarthik.dfs.core.windows.net/customer_analytics'
""")

print("Gold Customer Analytics table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_gold.customer_analytics
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

