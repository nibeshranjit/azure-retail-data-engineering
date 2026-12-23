# Databricks notebook source
from pyspark.sql import functions as F

catalog = "dbw_retail_nibesh11"

gold_path = "abfss://gold@stretailnibesh11.dfs.core.windows.net/"

# Create Gold schema
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {catalog}.gold
""")

print("Gold schema initialized successfully")

# COMMAND ----------

customers = spark.table(f"{catalog}.silver.customers")
products = spark.table(f"{catalog}.silver.products")
stores = spark.table(f"{catalog}.silver.stores")
orders = spark.table(f"{catalog}.silver.orders")
order_items = spark.table(f"{catalog}.silver.order_items")

print("Silver tables loaded successfully")

# COMMAND ----------

orders.groupBy("status").agg(
    F.count("*").alias("total_orders"),
    F.min("order_date").alias("first_order"),
    F.max("order_date").alias("last_order")
).show()

# COMMAND ----------

dim_customer = customers.select(
    "customer_id",
    "customer_name",
    "city"
)

display(dim_customer.limit(10))

# COMMAND ----------

dim_product = products.select(
    "product_id",
    "product_name",
    "category",
    "price_cad"
)

display(dim_product.limit(10))

# COMMAND ----------

dim_store = stores.select(
    "store_id",
    "store_name",
    "city",
    "province"
)

display(dim_store)

# COMMAND ----------

dim_date = spark.sql("""
    SELECT explode(
        sequence(
            DATE '2025-01-01',
            DATE '2025-12-31',
            INTERVAL 1 DAY
        )
    ) AS full_date
""")

dim_date = (
    dim_date
    .withColumn(
        "date_key",
        F.date_format("full_date", "yyyyMMdd").cast("int")
    )
    .withColumn("year", F.year("full_date"))
    .withColumn("quarter", F.quarter("full_date"))
    .withColumn("month", F.month("full_date"))
    .withColumn(
        "month_name",
        F.date_format("full_date", "MMMM")
    )
    .withColumn("day", F.dayofmonth("full_date"))
    .withColumn(
        "day_name",
        F.date_format("full_date", "EEEE")
    )
    .withColumn("week", F.weekofyear("full_date"))
    .withColumn(
        "is_weekend",
        F.dayofweek("full_date").isin(1, 7)
    )
)

display(dim_date.orderBy("full_date").limit(10))

# COMMAND ----------

print("Total customers:", dim_customer.count())
print("Total products:", dim_product.count())
print("Total stores:", dim_store.count())
print("Total dates:", dim_date.count())

# COMMAND ----------

dimensions = {
    "dim_customer": dim_customer,
    "dim_product": dim_product,
    "dim_store": dim_store,
    "dim_date": dim_date
}

for table_name, df in dimensions.items():

    df.createOrReplaceTempView("temp_dimension")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.gold.{table_name}
        USING DELTA
        LOCATION '{gold_path}{table_name}'
        AS SELECT * FROM temp_dimension
    """)

    print(f"{table_name}: {spark.table(f'{catalog}.gold.{table_name}').count()} records")

# COMMAND ----------

fact_sales = (
    order_items.alias("oi")
    .join(
        orders.alias("o"),
        on="order_id",
        how="inner"
    )
    .select(
        F.col("oi.order_item_id"),
        F.col("order_id"),
        F.col("o.customer_id"),
        F.col("oi.product_id"),
        F.col("o.store_id"),
        F.date_format(
            F.col("o.order_date"), "yyyyMMdd"
        ).cast("int").alias("date_key"),
        F.col("o.order_date"),
        F.col("o.status"),
        F.col("oi.quantity"),
        F.col("oi.unit_price_cad"),
        F.col("oi.line_total_cad")
    )
)

display(fact_sales.limit(10))

# COMMAND ----------

fact_sales = (
    fact_sales
    .withColumn(
        "revenue_cad",
        F.when(
            F.col("status") == "COMPLETED",
            F.col("line_total_cad")
        ).otherwise(F.lit(0))
    )
    .withColumn(
        "cancelled_amount_cad",
        F.when(
            F.col("status") == "CANCELLED",
            F.col("line_total_cad")
        ).otherwise(F.lit(0))
    )
    .withColumn(
        "returned_amount_cad",
        F.when(
            F.col("status") == "RETURNED",
            F.col("line_total_cad")
        ).otherwise(F.lit(0))
    )
)

display(fact_sales.limit(10))

# COMMAND ----------

fact_sales.groupBy("status").agg(
    F.countDistinct("order_id").alias("total_orders"),
    F.count("*").alias("total_items"),
    F.sum("quantity").alias("total_quantity"),
    F.sum("line_total_cad").alias("total_amount"),
    F.sum("revenue_cad").alias("revenue"),
    F.sum("cancelled_amount_cad").alias("cancelled_amount"),
    F.sum("returned_amount_cad").alias("returned_amount")
).show(truncate=False)

print("Total fact records:", fact_sales.count())
print("Unique order items:",
      fact_sales.select("order_item_id").distinct().count())

# COMMAND ----------

fact_sales.createOrReplaceTempView("temp_fact_sales")

spark.sql(f"""
    CREATE TABLE {catalog}.gold.fact_sales
    USING DELTA
    LOCATION '{gold_path}fact_sales'
    AS SELECT * FROM temp_fact_sales
""")

print("Gold fact_sales table created successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN dbw_retail_nibesh11.gold;

# COMMAND ----------

gold_tables = [
    "dim_customer",
    "dim_product",
    "dim_store",
    "dim_date",
    "fact_sales"
]

for table in gold_tables:

    df = spark.table(f"{catalog}.gold.{table}")

    print(f"{table}: {df.count()} records")

# COMMAND ----------

# MAGIC %md
# MAGIC