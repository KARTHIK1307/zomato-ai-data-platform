# Databricks notebook source
orders_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.orders"
)

orders_silver.printSchema()

print("Total rows:", orders_silver.count())

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    count,
    sum,
    round,
    avg
)

gold_daily_sales = (
    orders_silver
    .groupBy("order_date")
    .agg(
        count("order_id").alias("total_orders"),

        sum("is_successful_order").alias("successful_orders"),

        sum(
            when(col("order_status") == "cancelled", 1).otherwise(0)
        ).alias("cancelled_orders"),

        sum(
            when(col("order_status") == "refunded", 1).otherwise(0)
        ).alias("refunded_orders"),

        sum("sales_qty").alias("total_items_sold"),

        sum("subtotal").alias("gross_subtotal"),

        sum("discount").alias("total_discount"),

        sum("delivery_fee").alias("total_delivery_fee"),

        sum("gst").alias("total_gst"),

        sum("sales_amount").alias("total_sales_amount"),

        sum("net_sales_amount").alias("total_net_sales"),

        round(avg("sales_amount"), 2).alias("average_order_value")
    )
)

display(
    gold_daily_sales.orderBy("order_date")
)

# COMMAND ----------

from pyspark.sql.functions import round

gold_daily_sales = (
    gold_daily_sales
    .withColumn(
        "success_rate_pct",
        round(
            col("successful_orders") /
            col("total_orders") * 100,
            2
        )
    )
)

# COMMAND ----------

display(
    gold_daily_sales.orderBy("order_date")
)


# COMMAND ----------

gold_daily_sales_path = "abfss://gold@zomatodlakekarthik.dfs.core.windows.net/daily_sales"

(
    gold_daily_sales.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_daily_sales_path)
)

print("Gold Daily Sales written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_gold.daily_sales
    USING DELTA
    LOCATION 'abfss://gold@zomatodlakekarthik.dfs.core.windows.net/daily_sales'
""")

print("Gold Daily Sales table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_gold.daily_sales
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

