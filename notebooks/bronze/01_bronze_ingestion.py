# Databricks notebook source
display(dbutils.fs.ls("abfss://raw@zomatodlakekarthik.dfs.core.windows.net/"))

# COMMAND ----------

food_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("abfss://raw@zomatodlakekarthik.dfs.core.windows.net/food/food.csv")
)

display(food_df)

# COMMAND ----------

food_df.printSchema()

# COMMAND ----------

food_bronze_df = food_df.drop("_c0")

display(food_bronze_df)

# COMMAND ----------

(
    food_bronze_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("dbw_zomato_ai.zomato_bronze.food")
)

# COMMAND ----------

display(
    spark.sql("""
        SELECT *
        FROM dbw_zomato_ai.zomato_bronze.food
        LIMIT 10
    """)
)

# COMMAND ----------

spark.sql("DESCRIBE TABLE dbw_zomato_ai.zomato_bronze.food").show()

# COMMAND ----------

orders_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("abfss://raw@zomatodlakekarthik.dfs.core.windows.net/orders/orders.csv")
)

print("Number of input files:", len(orders_df.inputFiles()))

print("Number of rows:", orders_df.count())

display(orders_df.limit(10))

# COMMAND ----------

raw_base_path = "abfss://raw@zomatodlakekarthik.dfs.core.windows.net/"
bronze_base_path = "abfss://bronze@zomatodlakekarthik.dfs.core.windows.net/"
bronze_schema = "dbw_zomato_ai.zomato_bronze"


def ingest_to_bronze(dataset_name):

    source_path = f"{raw_base_path}{dataset_name}/{dataset_name}.csv"
    target_path = f"{bronze_base_path}{dataset_name}"
    target_table = f"{bronze_schema}.{dataset_name}"

    print(f"Reading: {source_path}")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(source_path)
    )

    # Clean column names
    for col_name in df.columns:
        new_name = (
            col_name
            .strip()
            .lower()
            .replace(" ", "_")
            .replace("-", "_")
            .replace(".", "_")
        )

        df = df.withColumnRenamed(col_name, new_name)

    print(f"Writing Delta data to: {target_path}")

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )

    # Register the physical Delta location as a Unity Catalog table
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target_table}
        USING DELTA
        LOCATION '{target_path}'
    """)

    print(f"Completed: {target_table}")

# COMMAND ----------

ingest_to_bronze("food")

# COMMAND ----------

ingest_to_bronze("menu")
ingest_to_bronze("restaurant")
ingest_to_bronze("reviews")
ingest_to_bronze("users")
ingest_to_bronze("orders")
ingest_to_bronze("order_items")

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL dbw_zomato_ai.zomato_bronze.orders
""").show(truncate=False)