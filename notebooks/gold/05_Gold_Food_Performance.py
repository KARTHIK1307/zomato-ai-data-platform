# Databricks notebook source
order_items_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.order_items"
)

food_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.food"
)

orders_silver = spark.table(
    "dbw_zomato_ai.zomato_silver.orders"
)

print("Order Items:", order_items_silver.count())
print("Food:", food_silver.count())
print("Orders:", orders_silver.count())

# COMMAND ----------

from pyspark.sql.functions import col

order_items_enriched = (
    order_items_silver.alias("oi")
    .join(
        orders_silver.select(
            "order_id",
            "order_status",
            "is_successful_order"
        ).alias("o"),
        col("oi.order_id") == col("o.order_id"),
        "left"
    )
    .select(
        col("oi.order_item_id"),
        col("oi.order_id"),
        col("oi.r_id"),
        col("oi.f_id"),
        col("oi.price"),
        col("oi.quantity"),
        col("oi.line_amount"),
        col("o.order_status"),
        col("o.is_successful_order")
    )
)

print(
    "Enriched order-item rows:",
    order_items_enriched.count()
)

display(order_items_enriched.limit(20))

# COMMAND ----------

food_enriched = (
    order_items_enriched.alias("oi")
    .join(
        food_silver.alias("f"),
        col("oi.f_id") == col("f.f_id"),
        "left"
    )
    .select(
        col("oi.order_item_id"),
        col("oi.order_id"),
        col("oi.r_id"),
        col("oi.f_id"),
        col("f.item").alias("food_name"),
        col("f.veg_or_non_veg"),
        col("oi.price"),
        col("oi.quantity"),
        col("oi.line_amount"),
        col("oi.order_status"),
        col("oi.is_successful_order")
    )
)

print(
    "Food-enriched rows:",
    food_enriched.count()
)

display(food_enriched.limit(20))

# COMMAND ----------

from pyspark.sql.functions import (
    countDistinct,
    sum,
    avg,
    round,
    count,
    when,
    col
)

gold_food_performance = (
    food_enriched
    .groupBy(
        "f_id",
        "food_name",
        "veg_or_non_veg"
    )
    .agg(
        countDistinct("order_id").alias("total_orders"),

        sum("quantity").alias("total_quantity_sold"),

        sum("line_amount").alias("total_sales_amount"),

        round(
            avg("price"),
            2
        ).alias("average_price"),

        sum(
            when(
                col("is_successful_order") == 1,
                col("quantity")
            ).otherwise(0)
        ).alias("successful_quantity_sold"),

        count(
            when(
                col("is_successful_order") == 1,
                col("order_item_id")
            )
        ).alias("successful_order_items")
    )
)

print(
    "Gold food rows:",
    gold_food_performance.count()
)

display(
    gold_food_performance
    .orderBy(
        col("total_quantity_sold").desc()
    )
    .limit(20)
)

# COMMAND ----------

print(
    "Distinct food IDs:",
    gold_food_performance
        .select("f_id")
        .distinct()
        .count()
)

print(
    "Gold food rows:",
    gold_food_performance.count()
)

# COMMAND ----------

gold_food_performance.groupBy(
    "f_id"
).count().filter(
    col("count") > 1
).show(20)

# COMMAND ----------

gold_food_path = "abfss://gold@zomatodlakekarthik.dfs.core.windows.net/food_performance"

(
    gold_food_performance.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_food_path)
)

print("Gold Food Performance written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_gold.food_performance
    USING DELTA
    LOCATION 'abfss://gold@zomatodlakekarthik.dfs.core.windows.net/food_performance'
""")

print("Gold Food Performance table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_gold.food_performance
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

