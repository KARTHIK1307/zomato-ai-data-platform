# Databricks notebook source
from pyspark.sql.functions import (
    col,
    sum,
    count,
    round,
    when
)

orders_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.orders"
)

order_items_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.order_items"
)

users_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.users"
)

restaurant_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.restaurant"
)

print("Orders:", orders_silver.count())
print("Order Items:", order_items_silver.count())
print("Users:", users_silver.count())
print("Restaurants:", restaurant_silver.count())

# COMMAND ----------

order_item_summary = (
    order_items_silver
    .groupBy("order_id")
    .agg(
        count("order_item_id").alias("total_order_items"),

        sum("quantity").alias("total_item_quantity"),

        sum("line_amount").alias("item_total_amount"),

        round(
            sum("line_amount") / sum("quantity"),
            2
        ).alias("average_item_price")
    )
)

print(
    "Orders represented in order_items:",
    order_item_summary.count()
)

display(
    order_item_summary.limit(20)
)

# COMMAND ----------

order_summary = (
    orders_silver.alias("o")
    .join(
        order_item_summary.alias("oi"),
        col("o.order_id") == col("oi.order_id"),
        "left"
    )
    .select(
        col("o.order_id"),
        col("o.order_timestamp"),
        col("o.order_date"),
        col("o.user_id"),
        col("o.r_id"),
        col("o.restaurant_city"),
        col("o.cuisine"),
        col("o.order_status"),
        col("o.currency"),
        col("o.payment_method"),

        col("o.items_count"),
        col("o.sales_qty"),

        col("oi.total_order_items"),
        col("oi.total_item_quantity"),
        col("oi.item_total_amount"),
        col("oi.average_item_price"),

        col("o.subtotal"),
        col("o.discount"),
        col("o.delivery_fee"),
        col("o.gst"),
        col("o.sales_amount"),
        col("o.net_sales_amount"),

        col("o.customer_rating"),
        col("o.delivery_time_min"),
        col("o.is_successful_order")
    )
)

print(
    "Order summary rows:",
    order_summary.count()
)

display(order_summary.limit(20))

# COMMAND ----------

order_summary = (
    order_summary.alias("o")
    .join(
        users_silver.alias("u"),
        col("o.user_id") == col("u.user_id"),
        "left"
    )
    .select(
        col("o.*"),

        col("u.name").alias("customer_name"),
        col("u.gender").alias("customer_gender"),
        col("u.age").alias("customer_age"),
        col("u.marital_status").alias("customer_marital_status"),
        col("u.occupation").alias("customer_occupation"),
        col("u.monthly_income").alias("customer_monthly_income"),
        col("u.educational_qualifications").alias(
            "customer_education"
        ),
        col("u.family_size").alias("customer_family_size")
    )
)

print(
    "Order summary rows:",
    order_summary.count()
)

display(order_summary.limit(20))

# COMMAND ----------

order_summary = (
    order_summary.alias("o")
    .join(
        restaurant_silver.alias("r"),
        col("o.r_id") == col("r.restaurant_id"),
        "left"
    )
    .select(
        col("o.*"),

        col("r.name").alias("restaurant_name"),
        col("r.city").alias("restaurant_master_city"),
        col("r.rating").alias("restaurant_rating"),
        col("r.rating_count").alias("restaurant_rating_count"),
        col("r.cost").alias("restaurant_cost"),
        col("r.cuisine").alias("restaurant_cuisine")
    )
)

print(
    "Order summary rows:",
    order_summary.count()
)

display(order_summary.limit(20))

# COMMAND ----------

print(
    "Gold order rows:",
    order_summary.count()
)

print(
    "Distinct order IDs:",
    order_summary
        .select("order_id")
        .distinct()
        .count()
)

# COMMAND ----------

order_summary.select(
    count(when(col("customer_name").isNull(), True))
        .alias("null_customer"),
    count(when(col("restaurant_name").isNull(), True))
        .alias("null_restaurant"),
    count(when(col("total_order_items").isNull(), True))
        .alias("null_order_items")
).show()

# COMMAND ----------

print(
    "Total orders:",
    order_summary.count()
)

print(
    "Orders with missing restaurant:",
    order_summary.filter(
        col("restaurant_name").isNull()
    ).count()
)

print(
    "Orders with restaurant:",
    order_summary.filter(
        col("restaurant_name").isNotNull()
    ).count()
)

# COMMAND ----------

order_summary.filter(
    col("restaurant_name").isNull()
).select(
    "order_id",
    "r_id",
    "restaurant_city",
    "restaurant_cuisine"
).show(20, truncate=False)

# COMMAND ----------

print("Gold order rows:", order_summary.count())

print(
    "Distinct order IDs:",
    order_summary
        .select("order_id")
        .distinct()
        .count()
)

print(
    "Missing restaurant records:",
    order_summary
        .filter(col("restaurant_name").isNull())
        .count()
)

# COMMAND ----------

gold_order_summary_path = "abfss://gold@zomatodlakekarthik.dfs.core.windows.net/order_summary"

(
    order_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_order_summary_path)
)

print("Gold Order Summary written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_gold.order_summary
    USING DELTA
    LOCATION 'abfss://gold@zomatodlakekarthik.dfs.core.windows.net/order_summary'
""")

print("Gold Order Summary table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_gold.order_summary
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

