# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer - Real-time Stock Data Ingestion
# MAGIC 
# MAGIC This notebook:
# MAGIC 1. Connects to Azure Event Hubs
# MAGIC 2. Streams stock quote data in real-time
# MAGIC 3. Writes raw data to Bronze Delta table
# MAGIC 4. Uses checkpointing for fault tolerance

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Event Hubs configuration
eventhub_namespace = "evhns-stock-stream"
eventhub_name = "stock-quotes"
consumer_group = "databricks-consumer"

# Get connection string from Databricks secrets
eventhub_connection_string = dbutils.secrets.get(scope="stock-analytics", key="eventhub-connection-string")

# Storage paths
bronze_path = "/mnt/bronze/stock_quotes"
checkpoint_path = "/mnt/checkpoints/bronze/stock_quotes"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Event Hubs Connection Configuration

# COMMAND ----------

# Event Hubs configuration for Spark
ehConf = {
  'eventhubs.connectionString': sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(eventhub_connection_string),
  'eventhubs.consumerGroup': consumer_group,
  'maxEventsPerTrigger': 1000  # Process max 1000 events per micro-batch
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Stock Quote Schema

# COMMAND ----------

# Define schema for incoming stock quote data
stock_quote_schema = StructType([
    StructField("symbol", StringType(), False),
    StructField("current_price", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("open", DoubleType(), True),
    StructField("previous_close", DoubleType(), True),
    StructField("timestamp", LongType(), True),
    StructField("change", DoubleType(), True),
    StructField("change_percent", DoubleType(), True),
    StructField("ingestion_time", StringType(), True),
    StructField("source", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Streaming DataFrame

# COMMAND ----------

# Read streaming data from Event Hubs
raw_stream = (
    spark
    .readStream
    .format("eventhubs")
    .options(**ehConf)
    .load()
)

# Display schema
print("Raw Event Hub Schema:")
raw_stream.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parse and Transform Bronze Data

# COMMAND ----------

# Parse JSON body and extract fields
bronze_stream = (
    raw_stream
    .select(
        # Event Hub metadata
        col("enqueuedTime").alias("eventhub_enqueued_time"),
        col("offset").alias("eventhub_offset"),
        col("sequenceNumber").alias("eventhub_sequence_number"),
        col("publisher").alias("eventhub_publisher"),
        col("partitionKey").alias("eventhub_partition_key"),
        
        # Parse JSON body
        from_json(
            col("body").cast("string"), 
            stock_quote_schema
        ).alias("data")
    )
    .select(
        # Flatten the data structure
        "eventhub_enqueued_time",
        "eventhub_offset",
        "eventhub_sequence_number",
        "data.*"
    )
    .withColumn("bronze_ingestion_time", current_timestamp())
    .withColumn("bronze_date", current_date())
)

# Display sample data (for development)
# display(bronze_stream)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze Delta Table

# COMMAND ----------

# Write stream to Bronze Delta table with checkpointing
query = (
    bronze_stream
    .writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")  # Allow schema evolution
    .partitionBy("bronze_date", "symbol")  # Partition for better query performance
    .start(bronze_path)
)

# Display stream status
print(f"Stream ID: {query.id}")
print(f"Stream Status: {query.status}")
print(f"Writing to: {bronze_path}")
print(f"Checkpoint: {checkpoint_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Monitor Streaming Query

# COMMAND ----------

# Monitor the stream (run this cell periodically)
from time import sleep

while query.isActive:
    # Get current status
    status = query.status
    
    print(f"Status: {status['message']}")
    print(f"Data available: {status.get('isDataAvailable', False)}")
    print(f"Is Trigger Active: {status.get('isTriggerActive', False)}")
    
    # Get recent progress
    recent_progress = query.recentProgress
    if recent_progress:
        latest = recent_progress[-1]
        print(f"\nLatest Progress:")
        print(f"  Timestamp: {latest.get('timestamp', 'N/A')}")
        print(f"  Input Rows: {latest.get('numInputRows', 0)}")
        print(f"  Processed Rows: {latest.get('processedRowsPerSecond', 0):.2f}/sec")
        print(f"  Batch ID: {latest.get('batchId', 'N/A')}")
    
    print("-" * 60)
    sleep(30)  # Check every 30 seconds

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Bronze Data

# COMMAND ----------

# Read Bronze table to verify data
bronze_df = spark.read.format("delta").load(bronze_path)

print(f"Total records in Bronze: {bronze_df.count()}")
print("\nSample data:")
display(bronze_df.orderBy(col("bronze_ingestion_time").desc()).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Quality Checks

# COMMAND ----------

# Check for nulls in critical fields
print("Data Quality Summary:")
bronze_df.select([
    count(when(col("symbol").isNull(), 1)).alias("null_symbols"),
    count(when(col("current_price").isNull(), 1)).alias("null_prices"),
    count(when(col("current_price") <= 0, 1)).alias("invalid_prices"),
    count("*").alias("total_records")
]).show()

# Get symbol distribution
print("\nRecords per symbol:")
bronze_df.groupBy("symbol").count().orderBy(col("count").desc()).show()

# Get date distribution
print("\nRecords per date:")
bronze_df.groupBy("bronze_date").count().orderBy("bronze_date").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stop Streaming Query (when needed)

# COMMAND ----------

# Uncomment to stop the stream
# query.stop()
# print("Stream stopped successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Delta Table (one-time setup)

# COMMAND ----------

# Create database if not exists
spark.sql("CREATE DATABASE IF NOT EXISTS stock_analytics")

# Register Bronze table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS stock_analytics.bronze_stock_quotes
    USING DELTA
    LOCATION '{bronze_path}'
""")

print("Bronze table registered successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table Optimization (run periodically)

# COMMAND ----------

# Optimize table for better query performance
spark.sql(f"OPTIMIZE stock_analytics.bronze_stock_quotes ZORDER BY (symbol, bronze_ingestion_time)")

# Vacuum old files (keep 7 days of history)
spark.sql(f"VACUUM stock_analytics.bronze_stock_quotes RETAIN 168 HOURS")

print("Table optimized successfully")
