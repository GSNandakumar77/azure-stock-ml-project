# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer - Data Cleaning & Validation
# MAGIC 
# MAGIC This notebook:
# MAGIC 1. Reads from Bronze Delta table
# MAGIC 2. Cleans and validates data
# MAGIC 3. Removes duplicates
# MAGIC 4. Adds data quality flags
# MAGIC 5. Writes to Silver Delta table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta

# Storage paths
bronze_path = "/mnt/bronze/stock_quotes"
silver_path = "/mnt/silver/stock_quotes_clean"
checkpoint_path = "/mnt/checkpoints/silver/stock_quotes_clean"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read from Bronze Layer

# COMMAND ----------

# Read Bronze data (can be batch or streaming)
# For batch processing:
bronze_df = spark.read.format("delta").load(bronze_path)

# For streaming:
# bronze_df = spark.readStream.format("delta").load(bronze_path)

print(f"Bronze records: {bronze_df.count()}")
bronze_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Cleaning Transformations

# COMMAND ----------

# Define data quality rules and transformations
silver_df = (
    bronze_df
    
    # 1. Remove duplicate records (based on symbol + timestamp)
    .withColumn(
        "row_num",
        row_number().over(
            Window.partitionBy("symbol", "timestamp")
            .orderBy(col("bronze_ingestion_time").desc())
        )
    )
    .filter(col("row_num") == 1)
    .drop("row_num")
    
    # 2. Filter out invalid prices (must be positive)
    .filter(
        (col("current_price") > 0) &
        (col("high") > 0) &
        (col("low") > 0) &
        (col("open") > 0) &
        (col("previous_close") > 0)
    )
    
    # 3. Validate price relationships
    .filter(
        (col("high") >= col("low")) &
        (col("high") >= col("current_price")) &
        (col("low") <= col("current_price"))
    )
    
    # 4. Convert Unix timestamp to datetime
    .withColumn("quote_datetime", from_unixtime(col("timestamp")))
    .withColumn("quote_date", to_date(from_unixtime(col("timestamp"))))
    
    # 5. Calculate additional metrics
    .withColumn(
        "intraday_range",
        col("high") - col("low")
    )
    .withColumn(
        "intraday_range_percent",
        ((col("high") - col("low")) / col("low")) * 100
    )
    .withColumn(
        "price_from_open",
        col("current_price") - col("open")
    )
    .withColumn(
        "price_from_open_percent",
        ((col("current_price") - col("open")) / col("open")) * 100
    )
    
    # 6. Add data quality flags
    .withColumn(
        "is_outlier",
        when(abs(col("change_percent")) > 20, True).otherwise(False)  # More than 20% change
    )
    .withColumn(
        "is_trading_hours",
        when(
            (hour(col("quote_datetime")).between(9, 16)) &  # Approximate market hours
            (dayofweek(col("quote_datetime")).between(2, 6)),  # Monday to Friday
            True
        ).otherwise(False)
    )
    
    # 7. Standardize symbol to uppercase
    .withColumn("symbol", upper(trim(col("symbol"))))
    
    # 8. Add processing metadata
    .withColumn("silver_processing_time", current_timestamp())
    .withColumn("data_quality_score", 
        when(col("is_outlier") == False, 100)
        .when(col("is_outlier") == True, 80)
        .otherwise(50)
    )
    
    # 9. Select and order columns
    .select(
        # Identifiers
        "symbol",
        "quote_date",
        "quote_datetime",
        "timestamp",
        
        # Price data
        "current_price",
        "open",
        "high",
        "low",
        "previous_close",
        
        # Change metrics
        "change",
        "change_percent",
        
        # Intraday metrics
        "intraday_range",
        "intraday_range_percent",
        "price_from_open",
        "price_from_open_percent",
        
        # Quality flags
        "is_outlier",
        "is_trading_hours",
        "data_quality_score",
        
        # Metadata
        "source",
        "ingestion_time",
        "bronze_ingestion_time",
        "silver_processing_time",
        "eventhub_enqueued_time"
    )
)

print(f"Silver records after cleaning: {silver_df.count()}")
display(silver_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Quality Summary

# COMMAND ----------

# Generate data quality report
quality_summary = silver_df.agg(
    count("*").alias("total_records"),
    countDistinct("symbol").alias("unique_symbols"),
    count(when(col("is_outlier") == True, 1)).alias("outlier_count"),
    count(when(col("is_trading_hours") == True, 1)).alias("trading_hours_count"),
    avg("data_quality_score").alias("avg_quality_score"),
    min("current_price").alias("min_price"),
    max("current_price").alias("max_price"),
    avg("current_price").alias("avg_price")
)

print("Data Quality Summary:")
display(quality_summary)

# Per-symbol statistics
symbol_stats = (
    silver_df
    .groupBy("symbol")
    .agg(
        count("*").alias("record_count"),
        avg("current_price").alias("avg_price"),
        min("current_price").alias("min_price"),
        max("current_price").alias("max_price"),
        avg("change_percent").alias("avg_change_percent"),
        count(when(col("is_outlier") == True, 1)).alias("outlier_count")
    )
    .orderBy(col("record_count").desc())
)

print("\nPer-Symbol Statistics:")
display(symbol_stats)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Silver Delta Table

# COMMAND ----------

# Write to Silver layer (batch mode)
(
    silver_df
    .write
    .format("delta")
    .mode("append")  # Use 'overwrite' for full refresh
    .partitionBy("quote_date", "symbol")
    .option("mergeSchema", "true")
    .save(silver_path)
)

print(f"Data written to Silver layer: {silver_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Alternative: Streaming Write

# COMMAND ----------

# For streaming processing (if reading from Bronze as stream):
# query = (
#     silver_df
#     .writeStream
#     .format("delta")
#     .outputMode("append")
#     .option("checkpointLocation", checkpoint_path)
#     .option("mergeSchema", "true")
#     .partitionBy("quote_date", "symbol")
#     .start(silver_path)
# )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Silver Table

# COMMAND ----------

# Register Silver table in metastore
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS stock_analytics.silver_stock_quotes_clean
    USING DELTA
    LOCATION '{silver_path}'
""")

# Add table properties
spark.sql(f"""
    ALTER TABLE stock_analytics.silver_stock_quotes_clean
    SET TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact' = 'true',
        'description' = 'Cleaned and validated stock quotes data'
    )
""")

print("Silver table registered successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Silver Data

# COMMAND ----------

# Read and verify Silver table
silver_table = spark.read.format("delta").load(silver_path)

print(f"Total records in Silver: {silver_table.count()}")
print("\nSchema:")
silver_table.printSchema()

print("\nSample data:")
display(
    silver_table
    .orderBy(col("silver_processing_time").desc())
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Profiling

# COMMAND ----------

# Statistical summary
print("Statistical Summary:")
display(silver_table.describe())

# Date range
print("\nDate Range:")
silver_table.select(
    min("quote_date").alias("earliest_date"),
    max("quote_date").alias("latest_date")
).show()

# Records per day
print("\nRecords per day:")
display(
    silver_table
    .groupBy("quote_date")
    .count()
    .orderBy("quote_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optimize Silver Table

# COMMAND ----------

# Optimize table for better query performance
spark.sql("OPTIMIZE stock_analytics.silver_stock_quotes_clean ZORDER BY (symbol, quote_datetime)")

# Vacuum old files (retain 7 days)
spark.sql("VACUUM stock_analytics.silver_stock_quotes_clean RETAIN 168 HOURS")

print("Silver table optimized successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Data Quality Report

# COMMAND ----------

# Create detailed data quality report
quality_report = silver_table.select(
    lit(datetime.now()).alias("report_timestamp"),
    count("*").alias("total_records"),
    countDistinct("symbol").alias("unique_symbols"),
    countDistinct("quote_date").alias("unique_dates"),
    
    # Quality metrics
    (count(when(col("is_outlier") == True, 1)) / count("*") * 100).alias("outlier_percentage"),
    (count(when(col("is_trading_hours") == True, 1)) / count("*") * 100).alias("trading_hours_percentage"),
    avg("data_quality_score").alias("avg_quality_score"),
    
    # Price metrics
    min("current_price").alias("min_price_overall"),
    max("current_price").alias("max_price_overall"),
    avg("current_price").alias("avg_price_overall"),
    
    # Change metrics
    min("change_percent").alias("min_change_percent"),
    max("change_percent").alias("max_change_percent"),
    avg("change_percent").alias("avg_change_percent")
)

print("Data Quality Report:")
display(quality_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Identify Data Issues

# COMMAND ----------

# Find outlier records
print("Top 10 Outliers (by change percent):")
display(
    silver_table
    .filter(col("is_outlier") == True)
    .orderBy(abs(col("change_percent")).desc())
    .select("symbol", "quote_datetime", "current_price", "change_percent", "data_quality_score")
    .limit(10)
)

# Find symbols with data issues
print("\nSymbols with highest outlier rates:")
display(
    silver_table
    .groupBy("symbol")
    .agg(
        count("*").alias("total_records"),
        count(when(col("is_outlier") == True, 1)).alias("outlier_count"),
        (count(when(col("is_outlier") == True, 1)) / count("*") * 100).alias("outlier_rate")
    )
    .filter(col("outlier_rate") > 5)
    .orderBy(col("outlier_rate").desc())
)
