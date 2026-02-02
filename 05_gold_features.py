# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer - ML Feature Engineering
# MAGIC 
# MAGIC This notebook:
# MAGIC 1. Reads from Silver Delta table
# MAGIC 2. Creates technical indicators
# MAGIC 3. Generates lag features
# MAGIC 4. Calculates rolling statistics
# MAGIC 5. Prepares ML-ready features for stock prediction

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import pandas as pd
import numpy as np

# Storage paths
silver_path = "/mnt/silver/stock_quotes_clean"
gold_features_path = "/mnt/gold/ml_features"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Silver Data

# COMMAND ----------

# Read Silver table
silver_df = spark.read.format("delta").load(silver_path)

# Sort by symbol and datetime for time series operations
silver_df = silver_df.orderBy("symbol", "quote_datetime")

print(f"Silver records: {silver_df.count()}")
display(silver_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Technical Indicators - Moving Averages

# COMMAND ----------

# Define window specifications for different time windows
window_7 = Window.partitionBy("symbol").orderBy("quote_datetime").rowsBetween(-6, 0)
window_14 = Window.partitionBy("symbol").orderBy("quote_datetime").rowsBetween(-13, 0)
window_30 = Window.partitionBy("symbol").orderBy("quote_datetime").rowsBetween(-29, 0)
window_60 = Window.partitionBy("symbol").orderBy("quote_datetime").rowsBetween(-59, 0)

# Calculate Simple Moving Averages (SMA)
features_df = (
    silver_df
    .withColumn("sma_7", avg("current_price").over(window_7))
    .withColumn("sma_14", avg("current_price").over(window_14))
    .withColumn("sma_30", avg("current_price").over(window_30))
    .withColumn("sma_60", avg("current_price").over(window_60))
)

# Calculate Exponential Moving Averages (EMA) approximation
# EMA = Price * k + EMA(previous) * (1 - k), where k = 2/(N+1)
features_df = (
    features_df
    .withColumn("ema_12_multiplier", lit(2.0 / (12 + 1)))
    .withColumn("ema_26_multiplier", lit(2.0 / (26 + 1)))
)

print("Moving averages calculated")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Technical Indicators - Volatility

# COMMAND ----------

# Calculate Rolling Standard Deviation (Volatility)
features_df = (
    features_df
    .withColumn("volatility_7", stddev("current_price").over(window_7))
    .withColumn("volatility_14", stddev("current_price").over(window_14))
    .withColumn("volatility_30", stddev("current_price").over(window_30))
)

# Calculate Average True Range (ATR) components
features_df = (
    features_df
    .withColumn("true_range",
        greatest(
            col("high") - col("low"),
            abs(col("high") - lag("current_price", 1).over(Window.partitionBy("symbol").orderBy("quote_datetime"))),
            abs(col("low") - lag("current_price", 1).over(Window.partitionBy("symbol").orderBy("quote_datetime")))
        )
    )
    .withColumn("atr_14", avg("true_range").over(window_14))
)

print("Volatility indicators calculated")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Technical Indicators - Momentum

# COMMAND ----------

# Calculate Rate of Change (ROC)
features_df = (
    features_df
    .withColumn("roc_1", 
        ((col("current_price") - lag("current_price", 1).over(Window.partitionBy("symbol").orderBy("quote_datetime"))) 
         / lag("current_price", 1).over(Window.partitionBy("symbol").orderBy("quote_datetime"))) * 100
    )
    .withColumn("roc_7",
        ((col("current_price") - lag("current_price", 7).over(Window.partitionBy("symbol").orderBy("quote_datetime")))
         / lag("current_price", 7).over(Window.partitionBy("symbol").orderBy("quote_datetime"))) * 100
    )
    .withColumn("roc_14",
        ((col("current_price") - lag("current_price", 14).over(Window.partitionBy("symbol").orderBy("quote_datetime")))
         / lag("current_price", 14).over(Window.partitionBy("symbol").orderBy("quote_datetime"))) * 100
    )
)

# Calculate RSI (Relative Strength Index) components
window_rsi_14 = Window.partitionBy("symbol").orderBy("quote_datetime").rowsBetween(-14, 0)

features_df = (
    features_df
    .withColumn("price_change", 
        col("current_price") - lag("current_price", 1).over(Window.partitionBy("symbol").orderBy("quote_datetime"))
    )
    .withColumn("gain", when(col("price_change") > 0, col("price_change")).otherwise(0))
    .withColumn("loss", when(col("price_change") < 0, abs(col("price_change"))).otherwise(0))
    .withColumn("avg_gain_14", avg("gain").over(window_rsi_14))
    .withColumn("avg_loss_14", avg("loss").over(window_rsi_14))
    .withColumn("rs", col("avg_gain_14") / (col("avg_loss_14") + 0.000001))  # Avoid division by zero
    .withColumn("rsi_14", 100 - (100 / (1 + col("rs"))))
)

print("Momentum indicators calculated")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Technical Indicators - Trend

# COMMAND ----------

# MACD (Moving Average Convergence Divergence) components
features_df = (
    features_df
    .withColumn("macd_line", col("sma_7") - col("sma_14"))  # Simplified MACD
    .withColumn("signal_line", avg(col("sma_7") - col("sma_14")).over(window_7))
    .withColumn("macd_histogram", col("macd_line") - col("signal_line"))
)

# Bollinger Bands
features_df = (
    features_df
    .withColumn("bb_middle", col("sma_14"))
    .withColumn("bb_upper", col("sma_14") + (2 * col("volatility_14")))
    .withColumn("bb_lower", col("sma_14") - (2 * col("volatility_14")))
    .withColumn("bb_width", col("bb_upper") - col("bb_lower"))
    .withColumn("bb_position", 
        (col("current_price") - col("bb_lower")) / (col("bb_upper") - col("bb_lower") + 0.000001)
    )
)

print("Trend indicators calculated")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lag Features for Time Series

# COMMAND ----------

# Create lag features (previous prices)
for lag_period in [1, 2, 3, 5, 7, 14]:
    features_df = features_df.withColumn(
        f"price_lag_{lag_period}",
        lag("current_price", lag_period).over(Window.partitionBy("symbol").orderBy("quote_datetime"))
    )

# Create lead feature (target variable for prediction)
features_df = features_df.withColumn(
    "price_next",  # Price at next timestamp (prediction target)
    lead("current_price", 1).over(Window.partitionBy("symbol").orderBy("quote_datetime"))
)

# Create binary target: will price go up or down?
features_df = features_df.withColumn(
    "price_direction",
    when(col("price_next") > col("current_price"), 1).otherwise(0)
)

print("Lag features created")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rolling Statistics

# COMMAND ----------

# Calculate rolling statistics
features_df = (
    features_df
    # Rolling max/min
    .withColumn("rolling_max_7", max("current_price").over(window_7))
    .withColumn("rolling_min_7", min("current_price").over(window_7))
    .withColumn("rolling_max_14", max("current_price").over(window_14))
    .withColumn("rolling_min_14", min("current_price").over(window_14))
    
    # Distance from rolling max/min
    .withColumn("distance_from_high_7", (col("rolling_max_7") - col("current_price")) / col("rolling_max_7"))
    .withColumn("distance_from_low_7", (col("current_price") - col("rolling_min_7")) / col("current_price"))
    
    # Rolling volume statistics (if available)
    .withColumn("price_range_7", col("rolling_max_7") - col("rolling_min_7"))
    .withColumn("price_position_7", 
        (col("current_price") - col("rolling_min_7")) / (col("rolling_max_7") - col("rolling_min_7") + 0.000001)
    )
)

print("Rolling statistics calculated")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Time-based Features

# COMMAND ----------

# Extract time-based features
features_df = (
    features_df
    .withColumn("hour", hour("quote_datetime"))
    .withColumn("day_of_week", dayofweek("quote_datetime"))
    .withColumn("day_of_month", dayofmonth("quote_datetime"))
    .withColumn("week_of_year", weekofyear("quote_datetime"))
    .withColumn("month", month("quote_datetime"))
    .withColumn("quarter", quarter("quote_datetime"))
    
    # Market session indicators
    .withColumn("is_market_open", 
        when((col("hour") >= 9) & (col("hour") <= 16) & (col("day_of_week").between(2, 6)), 1).otherwise(0)
    )
    .withColumn("is_morning_session",
        when((col("hour") >= 9) & (col("hour") < 12), 1).otherwise(0)
    )
    .withColumn("is_afternoon_session",
        when((col("hour") >= 12) & (col("hour") <= 16), 1).otherwise(0)
    )
)

print("Time-based features created")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Feature Selection & Cleanup

# COMMAND ----------

# Select final features for ML
ml_features_df = features_df.select(
    # Identifiers
    "symbol",
    "quote_date",
    "quote_datetime",
    
    # Price data
    "current_price",
    "open",
    "high",
    "low",
    "previous_close",
    
    # Change metrics
    "change",
    "change_percent",
    
    # Moving averages
    "sma_7", "sma_14", "sma_30", "sma_60",
    
    # Volatility
    "volatility_7", "volatility_14", "volatility_30",
    "atr_14",
    
    # Momentum
    "roc_1", "roc_7", "roc_14",
    "rsi_14",
    
    # Trend
    "macd_line", "signal_line", "macd_histogram",
    "bb_upper", "bb_middle", "bb_lower", "bb_width", "bb_position",
    
    # Lag features
    "price_lag_1", "price_lag_2", "price_lag_3", "price_lag_5", "price_lag_7", "price_lag_14",
    
    # Rolling statistics
    "rolling_max_7", "rolling_min_7", "rolling_max_14", "rolling_min_14",
    "distance_from_high_7", "distance_from_low_7",
    "price_range_7", "price_position_7",
    
    # Time features
    "hour", "day_of_week", "day_of_month", "month", "quarter",
    "is_market_open", "is_morning_session", "is_afternoon_session",
    
    # Target variables
    "price_next",
    "price_direction",
    
    # Metadata
    "silver_processing_time"
)

# Remove rows with null values in critical features (due to windowing)
ml_features_df = ml_features_df.na.drop(subset=["sma_14", "volatility_14", "rsi_14", "price_next"])

print(f"ML Features records: {ml_features_df.count()}")
display(ml_features_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Gold Layer

# COMMAND ----------

# Write ML features to Gold layer
(
    ml_features_df
    .write
    .format("delta")
    .mode("overwrite")  # Overwrite for full refresh
    .partitionBy("quote_date", "symbol")
    .option("mergeSchema", "true")
    .save(gold_features_path)
)

print(f"ML features written to: {gold_features_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Register Gold Table

# COMMAND ----------

# Create Gold table in metastore
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS stock_analytics.gold_ml_features
    USING DELTA
    LOCATION '{gold_features_path}'
""")

spark.sql(f"""
    ALTER TABLE stock_analytics.gold_ml_features
    SET TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact' = 'true',
        'description' = 'ML-ready features for stock price prediction'
    )
""")

print("Gold ML features table registered")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Feature Statistics

# COMMAND ----------

# Generate feature statistics
feature_stats = ml_features_df.select(
    count("*").alias("total_records"),
    countDistinct("symbol").alias("unique_symbols"),
    countDistinct("quote_date").alias("unique_dates"),
    
    # Price statistics
    avg("current_price").alias("avg_price"),
    min("current_price").alias("min_price"),
    max("current_price").alias("max_price"),
    
    # Technical indicator ranges
    avg("rsi_14").alias("avg_rsi"),
    min("rsi_14").alias("min_rsi"),
    max("rsi_14").alias("max_rsi"),
    
    avg("volatility_14").alias("avg_volatility"),
    
    # Target distribution
    (sum(when(col("price_direction") == 1, 1).otherwise(0)) / count("*") * 100).alias("pct_price_increases")
)

print("Feature Statistics:")
display(feature_stats)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Feature Correlation Analysis

# COMMAND ----------

# Sample data for correlation analysis
sample_df = ml_features_df.sample(fraction=0.1).toPandas()

# Select numeric columns
numeric_cols = [
    'current_price', 'sma_7', 'sma_14', 'volatility_14', 
    'rsi_14', 'macd_line', 'bb_position', 'price_direction'
]

correlation_matrix = sample_df[numeric_cols].corr()

print("Correlation with target (price_direction):")
print(correlation_matrix['price_direction'].sort_values(ascending=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optimize Gold Table

# COMMAND ----------

# Optimize for query performance
spark.sql("OPTIMIZE stock_analytics.gold_ml_features ZORDER BY (symbol, quote_datetime)")

print("Gold table optimized successfully")
