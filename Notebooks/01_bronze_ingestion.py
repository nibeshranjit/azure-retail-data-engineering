# Databricks notebook source
staging_path = "abfss://staging@stretailnibesh11.dfs.core.windows.net/"

display(dbutils.fs.ls(staging_path))


# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

# Define source and destination paths
source_path = "abfss://staging@stretailnibesh11.dfs.core.windows.net/retail/"

bronze_path = "abfss://bronze@stretailnibesh11.dfs.core.windows.net/"

# Get source files
files = dbutils.fs.ls(source_path)

# Check existing Bronze folders
existing_folders = {
    f.name.rstrip("/") for f in dbutils.fs.ls(bronze_path)
}

# Process CSV files
for file in files:

    if file.name.lower().endswith(".csv"):

        table_name = file.name[:-4]

        # Prevent duplicate ingestion
        if table_name in existing_folders:
            print(f"Skipping existing folder: {table_name}")
            continue

        print(f"Processing: {table_name}")

        # Read CSV file
        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .csv(file.path)
        )

        # Add metadata columns
        df = (
            df.withColumn("ingestion_timestamp", current_timestamp())
            .withColumn("source_file", lit(file.name))
        )

        # Write in Delta format
        (
            df.write
            .format("delta")
            .mode("append")
            .save(bronze_path + table_name)
        )

        print(f"Successfully loaded: {table_name}")

print("Bronze ingestion process finished!")

# COMMAND ----------

# Define Bronze path
bronze_path = "abfss://bronze@stretailnibesh11.dfs.core.windows.net/"

# List all Bronze folders
display(dbutils.fs.ls(bronze_path))

# COMMAND ----------

tables = ["customers", "order_items", "orders",
          "products", "stores"]

for table in tables:

    df = spark.read.format("delta").load(bronze_path + table)

    print(f"{table}: {df.count()} records")

# COMMAND ----------

# Create Bronze schema
spark.sql("""
    CREATE SCHEMA IF NOT EXISTS
    dbw_retail_nibesh11.bronze
""")

print("Bronze schema created successfully")

# COMMAND ----------

catalog = "dbw_retail_nibesh11"
schema = "bronze"

bronze_path = "abfss://bronze@stretailnibesh11.dfs.core.windows.net/"

tables = [
    "customers",
    "order_items",
    "orders",
    "products",
    "stores"
]

for table in tables:

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS
        {catalog}.{schema}.{table}
        USING DELTA
        LOCATION '{bronze_path}{table}'
    """)

    print(f"Registered: {table}")

# COMMAND ----------

display(spark.sql("""
    SHOW TABLES IN dbw_retail_nibesh11.bronze
"""))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM dbw_retail_nibesh11.bronze.customers
# MAGIC LIMIT 10;
# MAGIC