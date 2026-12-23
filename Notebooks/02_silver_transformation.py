# Databricks notebook source
catalog = "dbw_retail_nibesh11"

tables = [
    "customers",
    "order_items",
    "orders",
    "products",
    "stores"
]

for table in tables:

    print("=" * 50)
    print(f"Table: {table}")
    print("=" * 50)

    df = spark.table(f"{catalog}.bronze.{table}")

    df.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

# Define primary keys
primary_keys = {
    "customers": "customer_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "products": "product_id",
    "stores": "store_id"
}

# Perform data quality checks
for table, key in primary_keys.items():

    df = spark.table(f"{catalog}.bronze.{table}")

    print("=" * 50)
    print(f"Table: {table}")

    # Total records
    total = df.count()

    # Check duplicate primary keys
    duplicate_keys = (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"Total records: {total}")
    print(f"Duplicate key groups: {duplicate_keys}")

    # Check null and blank values
    missing = df.select([
        F.count(
            F.when(
                F.col(c).isNull() |
                (F.trim(F.col(c)) == ""),
                1
            )
        ).alias(c)
        for c in df.columns
        if c not in ["ingestion_timestamp", "source_file"]
    ])

    missing.show(truncate=False)

# COMMAND ----------

# Check order statuses
spark.table(f"{catalog}.bronze.orders") \
    .groupBy("status").count().show()

# Check date formats
spark.table(f"{catalog}.bronze.orders") \
    .select("order_date").distinct().show(10)

# Check product categories
spark.table(f"{catalog}.bronze.products") \
    .groupBy("category").count().show()

# Check customer cities
spark.table(f"{catalog}.bronze.customers") \
    .groupBy("city").count().show()

# Check store provinces
spark.table(f"{catalog}.bronze.stores") \
    .groupBy("province").count().show()

# COMMAND ----------

from pyspark.sql import functions as F

# Read Bronze customers table
customers_bronze = spark.table(
    f"{catalog}.bronze.customers"
)

# Apply text transformations
customers_silver = (
    customers_bronze
    .withColumn(
        "customer_name",
        F.trim(F.col("customer_name"))
    )
    .withColumn(
        "email",
        F.lower(F.trim(F.col("email")))
    )
    .withColumn(
        "city",
        F.initcap(F.trim(F.col("city")))
    )
)

# Verify standardized cities
customers_silver.groupBy("city") \
    .count() \
    .orderBy(F.desc("count")) \
    .show()

# COMMAND ----------

# Identify duplicate customer IDs
duplicate_customers = (
    customers_silver
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
)

display(duplicate_customers)

# COMMAND ----------

# Check null and empty values
customers_silver.select([
    F.count(
        F.when(
            F.col(c).isNull() |
            (F.trim(F.col(c)) == ""),
            1
        )
    ).alias(c)
    for c in [
        "customer_id",
        "customer_name",
        "email",
        "city"
    ]
]).show()

# COMMAND ----------

# Inspect duplicate customer records
duplicate_records = (
    customers_silver
    .filter(F.col("customer_id").isin("1", "2", "3", "4", "5"))
    .orderBy("customer_id")
)

display(duplicate_records)

# COMMAND ----------

# Remove duplicate business records
customers_silver = customers_silver.dropDuplicates(
    ["customer_id", "customer_name", "email", "city"]
)

# Verify record count
print("Before cleaning:", customers_bronze.count())
print("After cleaning:", customers_silver.count())

# COMMAND ----------

# Convert customer_id to integer
customers_silver = customers_silver.withColumn(
    "customer_id",
    F.expr("try_cast(customer_id AS INT)")
)

# Verify schema
customers_silver.printSchema()

# COMMAND ----------

customers_silver.select(
    F.count("*").alias("total_records"),
    F.countDistinct("customer_id").alias("unique_customers"),
    F.count(
        F.when(F.col("customer_id").isNull(), 1)
    ).alias("invalid_customer_ids"),
    F.count(
        F.when(F.col("email").isNull(), 1)
    ).alias("missing_emails")
).show()

# COMMAND ----------

# Create Silver schema
spark.sql("""
    CREATE SCHEMA IF NOT EXISTS
    dbw_retail_nibesh11.silver
""")

print("Silver schema created successfully")

# COMMAND ----------

# Define Silver storage path
silver_path = "abfss://silver@stretailnibesh11.dfs.core.windows.net/"

# Create temporary view
customers_silver.createOrReplaceTempView(
    "cleaned_customers"
)

# Create external Delta table
spark.sql(f"""
    CREATE TABLE dbw_retail_nibesh11.silver.customers
    USING DELTA
    LOCATION '{silver_path}customers'
    AS SELECT * FROM cleaned_customers
""")

print("Silver customers table created successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM dbw_retail_nibesh11.silver.customers
# MAGIC ORDER BY customer_id
# MAGIC LIMIT 10;

# COMMAND ----------

# Read Bronze products table
products_bronze = spark.table(
    f"{catalog}.bronze.products"
)

# Display sample records
display(products_bronze.limit(10))

# COMMAND ----------

# Check product categories
products_bronze.groupBy("category").count().show()

# Validate product prices
products_bronze.select(
    F.count("*").alias("total_products"),

    F.min(
        F.expr("try_cast(price_cad AS DECIMAL(12,2))")
    ).alias("minimum_price"),

    F.max(
        F.expr("try_cast(price_cad AS DECIMAL(12,2))")
    ).alias("maximum_price"),

    F.count(
        F.when(
            F.expr("try_cast(price_cad AS DECIMAL(12,2))").isNull(),
            1
        )
    ).alias("invalid_prices")
).show()

# COMMAND ----------

products_silver = (
    products_bronze
    .withColumn(
        "product_id",
        F.expr("try_cast(product_id AS INT)")
    )
    .withColumn(
        "product_name",
        F.trim(F.col("product_name"))
    )
    .withColumn(
        "category",
        F.initcap(F.trim(F.col("category")))
    )
    .withColumn(
        "price_cad",
        F.expr("try_cast(price_cad AS DECIMAL(12,2))")
    )
)

# Verify schema
products_silver.printSchema()

# Preview transformed data
display(products_silver.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F

# Define catalog
catalog = "dbw_retail_nibesh11"

# Define storage paths
bronze_path = "abfss://bronze@stretailnibesh11.dfs.core.windows.net/"
silver_path = "abfss://silver@stretailnibesh11.dfs.core.windows.net/"
gold_path = "abfss://gold@stretailnibesh11.dfs.core.windows.net/"

print("Configuration initialized successfully")

# COMMAND ----------

# Read Bronze stores table
stores_bronze = spark.table(
    f"{catalog}.bronze.stores"
)

# Apply transformations
stores_silver = (
    stores_bronze
    .withColumn(
        "store_id",
        F.expr("try_cast(store_id AS INT)")
    )
    .withColumn(
        "store_name",
        F.trim(F.col("store_name"))
    )
    .withColumn(
        "city",
        F.initcap(F.trim(F.col("city")))
    )
    .withColumn(
        "province",
        F.upper(F.trim(F.col("province")))
    )
)

# Verify transformed data
stores_silver.printSchema()
display(stores_silver)

# COMMAND ----------

stores_silver.select(
    F.count("*").alias("total_stores"),
    F.countDistinct("store_id").alias("unique_stores"),
    F.count(
        F.when(F.col("store_id").isNull(), 1)
    ).alias("invalid_ids")
).show()

# COMMAND ----------

stores_silver.createOrReplaceTempView(
    "cleaned_stores"
)

spark.sql(f"""
    CREATE TABLE dbw_retail_nibesh11.silver.stores
    USING DELTA
    LOCATION '{silver_path}stores'
    AS SELECT * FROM cleaned_stores
""")

print("Silver stores table created successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM dbw_retail_nibesh11.silver.stores
# MAGIC ORDER BY store_id;

# COMMAND ----------

orders_bronze = spark.table(
    f"{catalog}.bronze.orders"
)

display(orders_bronze.limit(100000))

# COMMAND ----------

orders_bronze.groupBy("status") \
    .count() \
    .orderBy(F.desc("count")) \
    .show()

# COMMAND ----------

orders_bronze.select(
    F.count("*").alias("total_orders"),

    F.countDistinct("order_id").alias("unique_orders"),

    F.count(
        F.when(
            F.expr("try_cast(order_id AS INT)").isNull(), 1
        )
    ).alias("invalid_order_ids"),

    F.count(
        F.when(
            F.expr("try_cast(order_date AS DATE)").isNull(), 1
        )
    ).alias("invalid_dates"),

    F.count(
        F.when(
            F.expr("try_cast(customer_id AS INT)").isNull(), 1
        )
    ).alias("invalid_customer_ids"),

    F.count(
        F.when(
            F.expr("try_cast(store_id AS INT)").isNull(), 1
        )
    ).alias("invalid_store_ids")
).show()

# COMMAND ----------

orders_silver = (
    orders_bronze
    .withColumn("order_id", F.col("order_id").cast("int"))
    .withColumn("order_date", F.col("order_date").cast("date"))
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("store_id", F.col("store_id").cast("int"))
    .withColumn("status", F.upper(F.trim(F.col("status"))))
)

orders_silver.printSchema()
display(orders_silver.limit(10))

# COMMAND ----------

orders_silver.groupBy("status") \
    .count() \
    .orderBy(F.desc("count")) \
    .show()

# COMMAND ----------

# Read Silver dimension tables
customers = spark.table(f"{catalog}.silver.customers")
stores = spark.table(f"{catalog}.silver.stores")

# Find orders with unmatched customers
invalid_customers = orders_silver.join(
    customers.select("customer_id"),
    on="customer_id",
    how="left_anti"
)

# Find orders with unmatched stores
invalid_stores = orders_silver.join(
    stores.select("store_id"),
    on="store_id",
    how="left_anti"
)

print("Unmatched customers:", invalid_customers.count())
print("Unmatched stores:", invalid_stores.count())

print("Unique order IDs after conversion:",
      orders_silver.select("order_id").distinct().count())

# COMMAND ----------

orders_silver.createOrReplaceTempView(
    "cleaned_orders"
)

spark.sql(f"""
    CREATE TABLE {catalog}.silver.orders
    USING DELTA
    LOCATION '{silver_path}orders'
    AS SELECT * FROM cleaned_orders
""")

print("Silver orders table created successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     status,
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     MIN(order_date) AS earliest_order,
# MAGIC     MAX(order_date) AS latest_order
# MAGIC FROM dbw_retail_nibesh11.silver.orders
# MAGIC GROUP BY status
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

order_items_bronze = spark.table(
    f"{catalog}.bronze.order_items"
)

display(order_items_bronze.limit(10))

# COMMAND ----------

order_items_bronze.select(
    F.count("*").alias("total_records"),

    F.countDistinct("order_item_id").alias("unique_items"),

    F.count(
        F.when(
            F.expr("try_cast(quantity AS INT)").isNull() |
            (F.expr("try_cast(quantity AS INT)") <= 0),
            1
        )
    ).alias("invalid_quantity"),

    F.count(
        F.when(
            F.expr("try_cast(unit_price_cad AS DECIMAL(12,2))").isNull() |
            (F.expr("try_cast(unit_price_cad AS DECIMAL(12,2))") <= 0),
            1
        )
    ).alias("invalid_prices")
).show()

# COMMAND ----------

order_items_silver = (
    order_items_bronze
    .withColumn(
        "order_item_id",
        F.expr("try_cast(order_item_id AS INT)")
    )
    .withColumn(
        "order_id",
        F.expr("try_cast(order_id AS INT)")
    )
    .withColumn(
        "product_id",
        F.expr("try_cast(product_id AS INT)")
    )
    .withColumn(
        "quantity",
        F.col("quantity").cast("int")
    )
    .withColumn(
        "unit_price_cad",
        F.col("unit_price_cad").cast("decimal(12,2)")
    )
    .withColumn(
        "line_total_cad",
        F.col("quantity") * F.col("unit_price_cad")
    )
)

order_items_silver.printSchema()

display(order_items_silver.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F

# Restore configuration
catalog = "dbw_retail_nibesh11"

silver_path = "abfss://silver@stretailnibesh11.dfs.core.windows.net/"

# Reload Bronze order items
order_items_bronze = spark.table(
    f"{catalog}.bronze.order_items"
)

# Recreate Silver DataFrame
order_items_silver = (
    order_items_bronze
    .withColumn("order_item_id",
                F.expr("try_cast(order_item_id AS INT)"))
    .withColumn("order_id",
                F.expr("try_cast(order_id AS INT)"))
    .withColumn("product_id",
                F.expr("try_cast(product_id AS INT)"))
    .withColumn("quantity",
                F.col("quantity").cast("int"))
    .withColumn("unit_price_cad",
                F.col("unit_price_cad").cast("decimal(12,2)"))
    .withColumn("line_total_cad",
                F.col("quantity") * F.col("unit_price_cad"))
)

print("Order items DataFrame restored successfully")

# COMMAND ----------

display(spark.sql("""
    SHOW TABLES IN dbw_retail_nibesh11.silver
"""))

# COMMAND ----------

display(dbutils.fs.ls(silver_path))

# COMMAND ----------

from pyspark.sql import functions as F

catalog = "dbw_retail_nibesh11"
silver_path = "abfss://silver@stretailnibesh11.dfs.core.windows.net/"

# Check existing Silver folders
folders = [
    f.name.rstrip("/")
    for f in dbutils.fs.ls(silver_path)
]

if "products" in folders:

    # Register existing Delta data
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.silver.products
        USING DELTA
        LOCATION '{silver_path}products'
    """)

else:

    # Read Bronze products
    products_bronze = spark.table(
        f"{catalog}.bronze.products"
    )

    # Transform products
    products_silver = (
        products_bronze
        .withColumn("product_id",
                    F.expr("try_cast(product_id AS INT)"))
        .withColumn("product_name",
                    F.trim(F.col("product_name")))
        .withColumn("category",
                    F.initcap(F.trim(F.col("category"))))
        .withColumn("price_cad",
                    F.expr("try_cast(price_cad AS DECIMAL(12,2))"))
    )

    # Create temporary view
    products_silver.createOrReplaceTempView(
        "cleaned_products"
    )

    # Save and register Delta table
    spark.sql(f"""
        CREATE TABLE {catalog}.silver.products
        USING DELTA
        LOCATION '{silver_path}products'
        AS SELECT * FROM cleaned_products
    """)

# Verify registered table
products = spark.table(f"{catalog}.silver.products")

print("Silver products table is available")
print("Total products:", products.count())

# COMMAND ----------

display(spark.sql("""
    SHOW TABLES IN dbw_retail_nibesh11.silver
"""))

# COMMAND ----------

# Read Silver tables
orders = spark.table(f"{catalog}.silver.orders")
products = spark.table(f"{catalog}.silver.products")

# Check unmatched orders
invalid_orders = order_items_silver.join(
    orders.select("order_id"),
    on="order_id",
    how="left_anti"
)

# Check unmatched products
invalid_products = order_items_silver.join(
    products.select("product_id"),
    on="product_id",
    how="left_anti"
)

print("Unmatched orders:", invalid_orders.count())
print("Unmatched products:", invalid_products.count())

# Validate converted order item IDs
order_items_silver.select(
    F.count("*").alias("total_records"),
    F.countDistinct("order_item_id").alias("unique_items"),
    F.count(
        F.when(F.col("order_item_id").isNull(), 1)
    ).alias("invalid_ids")
).show()

# COMMAND ----------

order_items_silver.createOrReplaceTempView(
    "cleaned_order_items"
)

spark.sql(f"""
    CREATE TABLE {catalog}.silver.order_items
    USING DELTA
    LOCATION '{silver_path}order_items'
    AS SELECT * FROM cleaned_order_items
""")

print("Silver order_items table created successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT 'customers' AS table_name, COUNT(*) AS records
# MAGIC FROM dbw_retail_nibesh11.silver.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'products', COUNT(*)
# MAGIC FROM dbw_retail_nibesh11.silver.products
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'stores', COUNT(*)
# MAGIC FROM dbw_retail_nibesh11.silver.stores
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'orders', COUNT(*)
# MAGIC FROM dbw_retail_nibesh11.silver.orders
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'order_items', COUNT(*)
# MAGIC FROM dbw_retail_nibesh11.silver.order_items;