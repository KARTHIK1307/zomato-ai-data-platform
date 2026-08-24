# Databricks notebook source
from pyspark.sql.functions import *

# COMMAND ----------

orders_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.orders"
)

restaurant_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.restaurant"
)

reviews_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.reviews"
)

print("Orders:", orders_silver.count())
print("Restaurants:", restaurant_silver.count())
print("Reviews:", reviews_silver.count())

# COMMAND ----------

print(
    "Distinct restaurant IDs in restaurant:",
    restaurant_silver.select("restaurant_id").distinct().count()
)

print(
    "Distinct r_id in orders:",
    orders_silver.select("r_id").distinct().count()
)

print(
    "Distinct restaurant IDs in reviews:",
    reviews_silver.select("restaurant_id").distinct().count()
)

# COMMAND ----------

restaurant_silver.groupBy(
    "restaurant_id"
).count().filter(
    col("count") > 1
).show(20)

# COMMAND ----------

from pyspark.sql.functions import (
    avg,
    count,
    round
)

restaurant_reviews = (
    reviews_silver
    .groupBy("restaurant_id")
    .agg(
        round(avg("rating"), 2).alias("average_rating"),
        count("review_id").alias("total_reviews")
    )
)

print(
    "Restaurants with reviews:",
    restaurant_reviews.count()
)

display(
    restaurant_reviews.orderBy(
        col("total_reviews").desc()
    ).limit(20)
)

# COMMAND ----------

restaurant_orders = (
    orders_silver
    .groupBy("r_id")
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

        sum("sales_qty").alias("total_items_sold"),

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
        ).alias("order_customer_rating")
    )
)

print(
    "Restaurants with orders:",
    restaurant_orders.count()
)

display(
    restaurant_orders.orderBy(
        col("total_orders").desc()
    ).limit(20)
)

# COMMAND ----------

gold_restaurant_performance = (
    restaurant_silver.alias("r")
    .join(
        restaurant_orders.alias("o"),
        col("r.restaurant_id") == col("o.r_id"),
        "left"
    )
    .join(
        restaurant_reviews.alias("rv"),
        col("r.restaurant_id") == col("rv.restaurant_id"),
        "left"
    )
    .select(
        col("r.restaurant_id"),
        col("r.name").alias("restaurant_name"),
        col("r.city"),
        col("r.cuisine"),
        col("r.rating").alias("restaurant_rating"),
        col("r.cost").alias("restaurant_cost"),

        col("o.total_orders"),
        col("o.successful_orders"),
        col("o.cancelled_orders"),
        col("o.refunded_orders"),
        col("o.total_items_sold"),
        col("o.total_sales_amount"),
        col("o.total_net_sales"),
        col("o.total_discount"),
        col("o.average_order_value"),
        col("o.average_delivery_time"),
        col("o.order_customer_rating"),

        col("rv.average_rating").alias("review_average_rating"),
        col("rv.total_reviews")
    )
)

print(
    "Gold restaurant rows:",
    gold_restaurant_performance.count()
)

display(
    gold_restaurant_performance.limit(20)
)

# COMMAND ----------

gold_restaurant_performance = (
    gold_restaurant_performance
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
    gold_restaurant_performance.limit(20)
)

# COMMAND ----------

print(
    "Gold restaurant rows:",
    gold_restaurant_performance.count()
)

print(
    "Distinct restaurant IDs:",
    gold_restaurant_performance
        .select("restaurant_id")
        .distinct()
        .count()
)

# COMMAND ----------

gold_restaurant_performance.printSchema()

# COMMAND ----------

print("Gold restaurant rows:", gold_restaurant_performance.count())

print(
    "Distinct restaurant IDs:",
    gold_restaurant_performance
        .select("restaurant_id")
        .distinct()
        .count()
)

gold_restaurant_performance.select(
    "total_orders",
    "successful_orders",
    "total_sales_amount",
    "total_net_sales",
    "average_order_value",
    "success_rate_pct"
).summary().show()

# COMMAND ----------

gold_restaurant_path = "abfss://gold@zomatodlakekarthik.dfs.core.windows.net/restaurant_performance"

(
    gold_restaurant_performance.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_restaurant_path)
)

print("Gold Restaurant Performance written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_gold.restaurant_performance
    USING DELTA
    LOCATION 'abfss://gold@zomatodlakekarthik.dfs.core.windows.net/restaurant_performance'
""")

print("Gold Restaurant Performance table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_gold.restaurant_performance
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

