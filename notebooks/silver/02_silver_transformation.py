# Databricks notebook source
food_bronze = spark.table(
    "dbw_zomato_ai.zomato_bronze.food"
)

food_bronze.printSchema()

display(food_bronze.limit(20))

# COMMAND ----------

print("Total rows:", food_bronze.count())

print("Columns:")
print(food_bronze.columns)

print("Null counts:")
food_bronze.select([
    __import__("pyspark").sql.functions.count(
        __import__("pyspark").sql.functions.when(
            __import__("pyspark").sql.functions.col(c).isNull(), c
        )
    ).alias(c)
    for c in food_bronze.columns
]).show()

# COMMAND ----------

from pyspark.sql.functions import col

# COMMAND ----------

print("Duplicate f_id count:")

food_bronze.groupBy("f_id") \
    .count() \
    .filter("count > 1") \
    .show(20)

# COMMAND ----------

print("Distinct f_id:", food_bronze.select("f_id").distinct().count())
print("Total rows:", food_bronze.count())

# COMMAND ----------

food_bronze.filter(
    ~col("f_id").rlike("^fd[0-9]+$")
).select("f_id", "item", "veg_or_non_veg").show(30, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, trim, lower

food_silver = (
    food_bronze
    # Keep only valid food IDs
    .filter(col("f_id").rlike("^fd[0-9]+$"))
    
    # Clean text columns
    .withColumn("f_id", trim(col("f_id")))
    .withColumn("item", trim(col("item")))
    .withColumn(
        "veg_or_non_veg",
        lower(trim(col("veg_or_non_veg")))
    )
    
    # Remove duplicate food IDs
    .dropDuplicates(["f_id"])
)

display(food_silver)

# COMMAND ----------

print("Bronze rows:", food_bronze.count())
print("Silver rows:", food_silver.count())

# COMMAND ----------

print("Invalid f_id rows:",
      food_bronze.filter(
          ~col("f_id").rlike("^fd[0-9]+$")
      ).count())

print("Distinct valid f_id:",
      food_bronze
      .filter(col("f_id").rlike("^fd[0-9]+$"))
      .select("f_id")
      .distinct()
      .count())

print("Valid rows:",
      food_bronze
      .filter(col("f_id").rlike("^fd[0-9]+$"))
      .count())

# COMMAND ----------

print("Silver null counts:")

food_silver.select([
    __import__("pyspark").sql.functions.count(
        __import__("pyspark").sql.functions.when(
            col(c).isNull(), c
        )
    ).alias(c)
    for c in food_silver.columns
]).show()

# COMMAND ----------

food_silver.filter(
    col("item").isNull() | col("veg_or_non_veg").isNull()
).select(
    "f_id", "item", "veg_or_non_veg"
).show(100, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, trim, lower, regexp_replace, when

food_silver = (
    food_bronze

    # Keep valid food IDs
    .filter(col("f_id").rlike("^fd[0-9]+$"))

    # Clean item name
    .withColumn(
        "item",
        trim(regexp_replace(col("item"), r"[\r\n]+", " "))
    )

    # Standardize veg/non-veg
    .withColumn(
        "veg_or_non_veg",
        lower(trim(col("veg_or_non_veg")))
    )

    # Remove records where item itself is missing
    .filter(col("item").isNotNull() & (col("item") != ""))

    # Preserve valid food records even when classification is missing
    .withColumn(
        "veg_or_non_veg",
        when(
            col("veg_or_non_veg").isNull() | (col("veg_or_non_veg") == ""),
            "unknown"
        ).otherwise(col("veg_or_non_veg"))
    )

    # Remove duplicate food IDs
    .dropDuplicates(["f_id"])
)

display(food_silver.limit(20))

# COMMAND ----------

print("Bronze rows:", food_bronze.count())
print("Silver rows:", food_silver.count())

food_silver.groupBy("veg_or_non_veg").count().show()

# COMMAND ----------

food_silver.filter(
    col("item").isNull() | (trim(col("item")) == "")
).count()

# COMMAND ----------

silver_path = "abfss://silver@zomatodlakekarthik.dfs.core.windows.net/food"

(
    food_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_path)
)

print("Silver data written to:", silver_path)

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_silver.food
    USING DELTA
    LOCATION 'abfss://silver@zomatodlakekarthik.dfs.core.windows.net/food'
""")

print("Silver table created successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_silver.food
""").select("location", "format", "numFiles").show(truncate=False)

# COMMAND ----------

display(
    spark.table("dbw_zomato_ai.zomato_silver.food").limit(20)
)

# COMMAND ----------

orders_bronze = spark.table(
    "dbw_zomato_ai.zomato_bronze.orders"
)

orders_bronze.printSchema()

print("Total rows:", orders_bronze.count())

display(orders_bronze.limit(20))

# COMMAND ----------

from pyspark.sql.functions import col, count, when, min, max

orders_bronze.select(
    count("*").alias("total_rows"),
    count(when(col("order_id").isNull(), True)).alias("null_order_id"),
    count(when(col("user_id").isNull(), True)).alias("null_user_id"),
    count(when(col("r_id").isNull(), True)).alias("null_restaurant_id"),
    count(when(col("order_date").isNull(), True)).alias("null_order_date"),
    count(when(col("sales_amount").isNull(), True)).alias("null_sales_amount"),
    count(when(col("order_status").isNull(), True)).alias("null_order_status")
).show()

# COMMAND ----------

orders_bronze.select(
    min("subtotal").alias("min_subtotal"),
    max("subtotal").alias("max_subtotal"),
    min("discount").alias("min_discount"),
    max("discount").alias("max_discount"),
    min("delivery_fee").alias("min_delivery_fee"),
    max("delivery_fee").alias("max_delivery_fee"),
    min("gst").alias("min_gst"),
    max("gst").alias("max_gst"),
    min("sales_amount").alias("min_sales_amount"),
    max("sales_amount").alias("max_sales_amount")
).show()

# COMMAND ----------

orders_bronze.groupBy("order_status") \
    .count() \
    .orderBy(col("count").desc()) \
    .show()

# COMMAND ----------

print("Total rows:", orders_bronze.count())

print(
    "Distinct order IDs:",
    orders_bronze.select("order_id").distinct().count()
)

# COMMAND ----------

orders_bronze.groupBy("order_id") \
    .count() \
    .filter(col("count") > 1) \
    .orderBy(col("count").desc()) \
    .show(20)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    lower,
    round,
    when,
    to_date,upper
)

orders_silver = (
    orders_bronze

    # Standardize string columns
    .withColumn(
        "restaurant_city",
        trim(col("restaurant_city"))
    )
    .withColumn(
        "cuisine",
        lower(trim(col("cuisine")))
    )
    .withColumn(
        "currency",
        upper(trim(col("currency")))
    )
    .withColumn(
        "payment_method",
        lower(trim(col("payment_method")))
    )
    .withColumn(
        "order_status",
        lower(trim(col("order_status")))
    )

    # Ensure order_date is derived consistently
    .withColumn(
        "order_date",
        to_date(col("order_timestamp"))
    )

    # Create useful derived metrics
    .withColumn(
        "net_sales_amount",
        round(
            col("subtotal")
            - col("discount")
            + col("delivery_fee")
            + col("gst"),
            2
        )
    )

    .withColumn(
        "is_successful_order",
        when(col("order_status") == "delivered", 1).otherwise(0)
    )
)

display(orders_silver.limit(20))

# COMMAND ----------

orders_silver.select(
    "subtotal",
    "discount",
    "delivery_fee",
    "gst",
    "sales_amount",
    "net_sales_amount"
).show(20)

# COMMAND ----------

mismatch_count = orders_silver.filter(
    col("sales_amount") != col("net_sales_amount")
).count()

print("Sales amount mismatches:", mismatch_count)

# COMMAND ----------

orders_silver.groupBy("order_status", "is_successful_order") \
    .count() \
    .orderBy("order_status") \
    .show()

# COMMAND ----------

orders_silver.filter(
    col("is_successful_order") == 1
).count()

# COMMAND ----------

silver_orders_path = "abfss://silver@zomatodlakekarthik.dfs.core.windows.net/orders"

(
    orders_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_orders_path)
)

print("Orders Silver written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_silver.orders
    USING DELTA
    LOCATION 'abfss://silver@zomatodlakekarthik.dfs.core.windows.net/orders'
""")

print("Silver orders table registered")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_silver.orders
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

order_items_bronze = spark.table(
    "dbw_zomato_ai.zomato_bronze.order_items"
)

order_items_bronze.printSchema()

print("Total rows:", order_items_bronze.count())

display(order_items_bronze.limit(20))

# COMMAND ----------

from pyspark.sql.functions import col, count, when, min, max

order_items_bronze.select(
    count("*").alias("total_rows"),
    count(when(col("order_item_id").isNull(), True)).alias("null_order_item_id"),
    count(when(col("order_id").isNull(), True)).alias("null_order_id"),
    count(when(col("r_id").isNull(), True)).alias("null_restaurant_id"),
    count(when(col("f_id").isNull(), True)).alias("null_food_id"),
    count(when(col("price").isNull(), True)).alias("null_price"),
    count(when(col("quantity").isNull(), True)).alias("null_quantity"),
    count(when(col("line_amount").isNull(), True)).alias("null_line_amount")
).show()

# COMMAND ----------

order_items_bronze.select(
    min("price").alias("min_price"),
    max("price").alias("max_price"),
    min("quantity").alias("min_quantity"),
    max("quantity").alias("max_quantity"),
    min("line_amount").alias("min_line_amount"),
    max("line_amount").alias("max_line_amount")
).show()

# COMMAND ----------

order_items_bronze.filter(
    col("price") == 0
).select(
    "order_item_id",
    "order_id",
    "r_id",
    "f_id",
    "price",
    "quantity",
    "line_amount"
).show(20, truncate=False)

# COMMAND ----------

zero_price_count = order_items_bronze.filter(
    col("price") == 0
).count()

print("Zero-price records:", zero_price_count)

# COMMAND ----------

line_amount_mismatch = order_items_bronze.filter(
    col("line_amount") != (col("price") * col("quantity"))
).count()

print("Line amount mismatches:", line_amount_mismatch)

# COMMAND ----------

non_zero_price_mismatches = order_items_bronze.filter(
    (col("price") > 0) &
    (col("line_amount") != (col("price") * col("quantity")))
).count()

print("Mismatches where price > 0:", non_zero_price_mismatches)

# COMMAND ----------

order_items_bronze.filter(
    col("line_amount") != (col("price") * col("quantity"))
).select(
    "order_item_id",
    "order_id",
    "f_id",
    "price",
    "quantity",
    "line_amount"
).show(50, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import expr

order_items_bronze.filter(
    col("line_amount") != (col("price") * col("quantity"))
).withColumn(
    "expected_amount",
    col("price") * col("quantity")
).withColumn(
    "difference",
    col("line_amount") - col("price") * col("quantity")
).select(
    "price",
    "quantity",
    "expected_amount",
    "line_amount",
    "difference"
).show(50)

# COMMAND ----------

order_items_bronze.withColumn(
    "expected_line_amount",
    col("price") * col("quantity")
).withColumn(
    "pricing_difference",
    col("line_amount") - col("price") * col("quantity")
).groupBy(
    "pricing_difference"
).count().orderBy(
    col("pricing_difference")
).show(30)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    when
)

order_items_silver = (
    order_items_bronze

    # Derived expected amount
    .withColumn(
        "expected_line_amount",
        col("price") * col("quantity")
    )

    # Difference between source and expected amount
    .withColumn(
        "pricing_difference",
        col("line_amount") - col("expected_line_amount")
    )

    # Data quality classification
    .withColumn(
        "pricing_status",
        when(
            col("pricing_difference") == 0,
            "valid"
        ).otherwise("adjusted")
    )

    # Ensure each order item is unique
    .dropDuplicates(["order_item_id"])
)

print("Bronze rows:", order_items_bronze.count())
print("Silver rows:", order_items_silver.count())

display(order_items_silver.limit(20))

# COMMAND ----------

order_items_silver.groupBy("pricing_status").count().show()

# COMMAND ----------

print(
    "Distinct order_item_id:",
    order_items_silver.select("order_item_id").distinct().count()
)

# COMMAND ----------

silver_order_items_path = "abfss://silver@zomatodlakekarthik.dfs.core.windows.net/order_items"

(
    order_items_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_order_items_path)
)

print("Order Items Silver written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_silver.order_items
    USING DELTA
    LOCATION 'abfss://silver@zomatodlakekarthik.dfs.core.windows.net/order_items'
""")

print("Silver order_items table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_silver.order_items
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

users_bronze = spark.table(
    "dbw_zomato_ai.zomato_bronze.users"
)

users_bronze.printSchema()

print("Total rows:", users_bronze.count())

display(users_bronze.limit(20))

# COMMAND ----------

from pyspark.sql.functions import col, count, when

users_bronze.select([
    count(
        when(col(c).isNull(), c)
    ).alias(c)
    for c in users_bronze.columns
]).show()

# COMMAND ----------

print("Total rows:", users_bronze.count())

print(
    "Distinct user_id:",
    users_bronze.select("user_id").distinct().count()
)

# COMMAND ----------

users_bronze.groupBy("user_id") \
    .count() \
    .filter(col("count") > 1) \
    .show(20)

# COMMAND ----------

users_bronze.select(
    "monthly_income"
).distinct().show(50, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col, trim, lower

users_silver = (
    users_bronze

    # Remove CSV index column
    .drop("_c0")

    # Clean text fields
    .withColumn("name", trim(col("name")))
    .withColumn("email", lower(trim(col("email"))))
    .withColumn("gender", lower(trim(col("gender"))))
    .withColumn("marital_status", lower(trim(col("marital_status"))))
    .withColumn("occupation", trim(col("occupation")))
    .withColumn(
        "monthly_income",
        trim(col("monthly_income"))
    )
    .withColumn(
        "educational_qualifications",
        trim(col("educational_qualifications"))
    )
)

print("Bronze columns:", len(users_bronze.columns))
print("Silver columns:", len(users_silver.columns))
print("Silver rows:", users_silver.count())

display(users_silver.limit(20))

# COMMAND ----------

print("Silver rows:", users_silver.count())
print("Distinct user IDs:", users_silver.select("user_id").distinct().count())

users_silver.groupBy("monthly_income").count().show()

# COMMAND ----------

silver_users_path = "abfss://silver@zomatodlakekarthik.dfs.core.windows.net/users"

(
    users_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_users_path)
)

print("Users Silver written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_silver.users
    USING DELTA
    LOCATION 'abfss://silver@zomatodlakekarthik.dfs.core.windows.net/users'
""")

print("Silver users table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_silver.users
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

restaurant_bronze = spark.table(
    "dbw_zomato_ai.zomato_bronze.restaurant"
)

restaurant_bronze.printSchema()

print("Total rows:", restaurant_bronze.count())

display(restaurant_bronze.limit(20))

# COMMAND ----------

from pyspark.sql.functions import col, count, when

restaurant_bronze.select([
    count(
        when(col(c).isNull(), c)
    ).alias(c)
    for c in restaurant_bronze.columns
]).show()

# COMMAND ----------

print("Total rows:", restaurant_bronze.count())

print(
    "Distinct restaurant IDs:",
    restaurant_bronze.select("id").distinct().count()
)

# COMMAND ----------

restaurant_bronze.groupBy("id") \
    .count() \
    .filter(col("count") > 1) \
    .orderBy(col("count").desc()) \
    .show(20)

# COMMAND ----------

restaurant_bronze.select(
    "rating",
    "rating_count",
    "cost"
).distinct().show(50, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    lower,
    regexp_replace,
    regexp_extract,
    when,
    expr
)

restaurant_silver = (
    restaurant_bronze

    # Rename restaurant ID
    .withColumnRenamed("id", "restaurant_id")

    # Clean text columns
    .withColumn("name", trim(col("name")))
    .withColumn("city", trim(col("city")))
    .withColumn("cuisine", lower(trim(col("cuisine"))))
    .withColumn("lic_no", trim(col("lic_no")))
    .withColumn("link", trim(col("link")))
    .withColumn("address", trim(col("address")))
    .withColumn("menu", trim(col("menu")))

    # Rating: "--" means no rating
    .withColumn(
        "rating",
        when(
            trim(col("rating")) == "--",
            None
        ).otherwise(
            expr("try_cast(rating AS DOUBLE)")
        )
    )

    # Rating count: extract numeric portion safely
    .withColumn(
        "rating_count",
        when(
            trim(col("rating_count")) == "Too Few Ratings",
            0
        ).otherwise(
            expr("""
                try_cast(
                    regexp_extract(trim(rating_count), '([0-9]+)', 1)
                    AS INT
                )
            """)
        )
    )

    # Cost: remove ₹, spaces and commas, then safely cast
    .withColumn(
        "cost",
        expr("""
            try_cast(
                regexp_replace(trim(cost), '[₹,\\s]', '')
                AS INT
            )
        """)
    )
)

print("Bronze rows:", restaurant_bronze.count())
print("Silver rows:", restaurant_silver.count())
print("Silver columns:", len(restaurant_silver.columns))

# COMMAND ----------

display(
    restaurant_silver.select(
        "restaurant_id",
        "rating",
        "rating_count",
        "cost"
    ).limit(20)
)

# COMMAND ----------

print("Silver rows:", restaurant_silver.count())

print(
    "Distinct restaurant IDs:",
    restaurant_silver.select("restaurant_id").distinct().count()
)

# COMMAND ----------

restaurant_silver.select(
    "rating",
    "rating_count",
    "cost"
).summary().show()

# COMMAND ----------

restaurant_silver.filter(
    col("cost") > 5000
).select(
    "restaurant_id",
    "name",
    "cost"
).orderBy(
    col("cost").desc()
).show(30, truncate=False)

# COMMAND ----------

restaurant_silver.select(
    count(when(col("rating").isNull(), True)).alias("null_rating"),
    count(when(col("rating_count").isNull(), True)).alias("null_rating_count"),
    count(when(col("cost").isNull(), True)).alias("null_cost")
).show()

# COMMAND ----------

restaurant_silver.groupBy("cost") \
    .count() \
    .orderBy(col("cost").desc()) \
    .show(30)

# COMMAND ----------

restaurant_silver.filter(
    col("cost").isNull()
).select(
    "restaurant_id",
    "name",
    "cost"
).show(20, truncate=False)

# COMMAND ----------

restaurant_bronze.filter(
    ~col("id").rlike("^[0-9]+$")
).select(
    "id",
    "name",
    "city",
    "rating",
    "rating_count",
    "cost"
).show(50, truncate=False)

# COMMAND ----------

print(
    "Malformed restaurant IDs:",
    restaurant_bronze.filter(
        ~col("id").rlike("^[0-9]+$")
    ).count()
)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    lower,
    regexp_replace,
    when,
    expr
)

restaurant_silver = (
    restaurant_bronze

    # Keep only valid numeric restaurant IDs
    .filter(col("id").rlike("^[0-9]+$"))

    # Rename restaurant ID
    .withColumnRenamed("id", "restaurant_id")

    # Clean text columns
    .withColumn("name", trim(col("name")))
    .withColumn("city", trim(col("city")))
    .withColumn("cuisine", lower(trim(col("cuisine"))))
    .withColumn("lic_no", trim(col("lic_no")))
    .withColumn("link", trim(col("link")))
    .withColumn("address", trim(col("address")))
    .withColumn("menu", trim(col("menu")))

    # Rating: "--" means no rating
    .withColumn(
        "rating",
        when(
            trim(col("rating")) == "--",
            None
        ).otherwise(
            expr("try_cast(rating AS DOUBLE)")
        )
    )

    # Rating count: extract numeric portion
    .withColumn(
        "rating_count",
        when(
            trim(col("rating_count")) == "Too Few Ratings",
            0
        ).otherwise(
            expr("""
                try_cast(
                    regexp_extract(trim(rating_count), '([0-9]+)', 1)
                    AS INT
                )
            """)
        )
    )

    # Cost: remove ₹, spaces and commas
    .withColumn(
        "cost",
        expr("""
            try_cast(
                regexp_replace(trim(cost), '[₹,\\s]', '')
                AS INT
            )
        """)
    )
)

print("Bronze rows:", restaurant_bronze.count())
print("Silver rows:", restaurant_silver.count())
print("Silver columns:", len(restaurant_silver.columns))

# COMMAND ----------

print(
    "Distinct restaurant IDs:",
    restaurant_silver
        .select("restaurant_id")
        .distinct()
        .count()
)

# COMMAND ----------

silver_restaurant_path = "abfss://silver@zomatodlakekarthik.dfs.core.windows.net/restaurant"

(
    restaurant_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_restaurant_path)
)

print("Restaurant Silver written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_silver.restaurant
    USING DELTA
    LOCATION 'abfss://silver@zomatodlakekarthik.dfs.core.windows.net/restaurant'
""")

print("Silver restaurant table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_silver.restaurant
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

reviews_bronze = spark.table(
    "dbw_zomato_ai.zomato_bronze.reviews"
)

reviews_bronze.printSchema()

print("Total rows:", reviews_bronze.count())

display(reviews_bronze.limit(20))

# COMMAND ----------

from pyspark.sql.functions import col, count, when

reviews_bronze.select([
    count(
        when(col(c).isNull(), c)
    ).alias(c)
    for c in reviews_bronze.columns
]).show()

# COMMAND ----------

print("Total rows:", reviews_bronze.count())

print(
    "Distinct review IDs:",
    reviews_bronze.select("review_id").distinct().count()
)

# COMMAND ----------

reviews_bronze.groupBy("review_id") \
    .count() \
    .filter(col("count") > 1) \
    .show(20)

# COMMAND ----------

reviews_bronze.select(
    col("rating")
).distinct().orderBy("rating").show()

# COMMAND ----------

from pyspark.sql.functions import min, max

reviews_bronze.select(
    min("review_date").alias("min_review_date"),
    max("review_date").alias("max_review_date")
).show()

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    when
)

reviews_silver = (
    reviews_bronze

    # Clean review comment
    .withColumn(
        "comment",
        trim(col("comment"))
    )

    # Classify rating
    .withColumn(
        "rating_category",
        when(col("rating") >= 4, "positive")
        .when(col("rating") == 3, "neutral")
        .otherwise("negative")
    )
)

print("Bronze rows:", reviews_bronze.count())
print("Silver rows:", reviews_silver.count())
print("Silver columns:", len(reviews_silver.columns))

display(reviews_silver.limit(20))

# COMMAND ----------

reviews_silver.groupBy(
    "rating_category"
).count().orderBy(
    "rating_category"
).show()

# COMMAND ----------

print(
    "Distinct review IDs:",
    reviews_silver.select("review_id").distinct().count()
)


# COMMAND ----------

silver_reviews_path = "abfss://silver@zomatodlakekarthik.dfs.core.windows.net/reviews"

(
    reviews_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_reviews_path)
)

print("Reviews Silver written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_silver.reviews
    USING DELTA
    LOCATION 'abfss://silver@zomatodlakekarthik.dfs.core.windows.net/reviews'
""")

print("Silver reviews table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_silver.reviews
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)

# COMMAND ----------

menu_bronze = spark.table(
    "dbw_zomato_ai.zomato_bronze.menu"
)

menu_bronze.printSchema()

print("Total rows:", menu_bronze.count())

display(menu_bronze.limit(20))

# COMMAND ----------

from pyspark.sql.functions import col, count, when

menu_bronze.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in menu_bronze.columns
]).show()

# COMMAND ----------

print("Total rows:", menu_bronze.count())
print("Distinct menu IDs:", menu_bronze.select("menu_id").distinct().count())
print("Distinct restaurant IDs:", menu_bronze.select("r_id").distinct().count())
print("Distinct food IDs:", menu_bronze.select("f_id").distinct().count())

# COMMAND ----------

menu_bronze.select(
    "price"
).distinct().show(50, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    lower,
    expr
)

menu_silver = (
    menu_bronze

    # Clean identifiers
    .withColumn(
        "menu_id",
        trim(col("menu_id"))
    )
    .withColumn(
        "f_id",
        trim(col("f_id"))
    )

    # Standardize cuisine
    .withColumn(
        "cuisine",
        lower(trim(col("cuisine")))
    )

    # Convert price from string to numeric
    .withColumn(
        "price",
        expr("try_cast(trim(price) AS DOUBLE)")
    )
)

print("Bronze rows:", menu_bronze.count())
print("Silver rows:", menu_silver.count())
print("Silver columns:", len(menu_silver.columns))

display(menu_silver.limit(20))

# COMMAND ----------

menu_silver.select(
    "price"
).summary().show()

# COMMAND ----------

menu_bronze.filter(
    menu_bronze.price.isNotNull()
).select(
    "price"
).distinct().show(100, truncate=False)


# COMMAND ----------

menu_silver.filter(
    col("price").isNull()
).select(
    "menu_id",
    "r_id",
    "f_id",
    "cuisine"
).show(50, truncate=False)

# COMMAND ----------

menu_bronze.filter(
    ~col("price").rlike(r"^[0-9]+(\.[0-9]+)?$")
).select(
    "price"
).distinct().show(100, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    lower,
    regexp_extract,
    expr
)

menu_silver = (
    menu_bronze

    # Clean menu ID
    .withColumn(
        "menu_id",
        trim(col("menu_id"))
    )

    # Clean food ID
    .withColumn(
        "f_id",
        trim(col("f_id"))
    )

    # Clean cuisine
    .withColumn(
        "cuisine",
        lower(trim(col("cuisine")))
    )

    # Extract numeric price
    # Handles:
    # 40.0
    # 65.0
    # ₹200 FOR TWO
    # ₹1200 FOR TWO
    .withColumn(
        "price",
        expr("""
            try_cast(
                regexp_extract(
                    trim(price),
                    '([0-9]+(?:\\.[0-9]+)?)',
                    1
                ) AS DOUBLE
            )
        """)
    )
)

print("Bronze rows:", menu_bronze.count())
print("Silver rows:", menu_silver.count())
print("Silver columns:", len(menu_silver.columns))

display(menu_silver.limit(20))

# COMMAND ----------

menu_silver.select(
    "price"
).summary().show()

# COMMAND ----------

menu_silver.select(
    count(when(col("price").isNull(), True)).alias("null_price")
).show()

# COMMAND ----------

from pyspark.sql.functions import col

menu_silver.groupBy(
    "r_id",
    "f_id"
).count().filter(
    col("count") > 1
).show(20)


# COMMAND ----------

print(
    "Duplicate restaurant-food combinations:",
    menu_silver.groupBy("r_id", "f_id")
        .count()
        .filter(col("count") > 1)
        .count()
)

# COMMAND ----------

menu_silver.filter(
    (col("r_id") == 158203) &
    (col("f_id") == "fd0")
).show(truncate=False)

# COMMAND ----------

print(
    "Exact duplicate rows:",
    menu_silver.dropDuplicates().count()
)

print(
    "Total rows:",
    menu_silver.count()
)

# COMMAND ----------

silver_menu_path = "abfss://silver@zomatodlakekarthik.dfs.core.windows.net/menu"

(
    menu_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_menu_path)
)

print("Menu Silver written successfully")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS dbw_zomato_ai.zomato_silver.menu
    USING DELTA
    LOCATION 'abfss://silver@zomatodlakekarthik.dfs.core.windows.net/menu'
""")

print("Silver menu table registered successfully")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_silver.menu
""").select(
    "location",
    "format",
    "numFiles"
).show(truncate=False)