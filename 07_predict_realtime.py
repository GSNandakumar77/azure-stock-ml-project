# Databricks notebook source
# MAGIC %md
# MAGIC # Real-time Stock Price Prediction
# MAGIC 
# MAGIC This notebook:
# MAGIC 1. Loads the trained ML model from MLflow
# MAGIC 2. Reads latest data from Gold features table
# MAGIC 3. Makes real-time predictions
# MAGIC 4. Writes predictions back to Gold layer

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports & Configuration

# COMMAND ----------

import mlflow
import mlflow.keras
import numpy as np
import pandas as pd
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
import joblib

# Model configuration
symbol_to_predict = "AAPL"
model_name = f"stock_price_predictor_{symbol_to_predict}"

# Storage paths
gold_features_path = "/mnt/gold/ml_features"
predictions_path = "/mnt/gold/ml_predictions"
model_artifacts_path = "/mnt/gold/model_artifacts"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Model from MLflow

# COMMAND ----------

# Load production model
model_uri = f"models:/{model_name}/Production"

try:
    model = mlflow.keras.load_model(model_uri)
    print(f"✅ Model loaded successfully: {model_name}")
    print(f"Model URI: {model_uri}")
except Exception as e:
    print(f"❌ Error loading model: {str(e)}")
    print("Attempting to load latest version...")
    
    # Fallback: load latest version
    model_uri = f"models:/{model_name}/latest"
    model = mlflow.keras.load_model(model_uri)
    print(f"✅ Loaded latest model version")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Model Artifacts (Scalers)

# COMMAND ----------

# Load scalers
try:
    # Copy from ADLS to local
    dbutils.fs.cp(f"{model_artifacts_path}/scaler_X.pkl", "file:/tmp/scaler_X.pkl")
    dbutils.fs.cp(f"{model_artifacts_path}/scaler_y.pkl", "file:/tmp/scaler_y.pkl")
    
    scaler_X = joblib.load('/tmp/scaler_X.pkl')
    scaler_y = joblib.load('/tmp/scaler_y.pkl')
    
    print("✅ Scalers loaded successfully")
except Exception as e:
    print(f"❌ Error loading scalers: {str(e)}")

# Load feature columns
feature_columns_text = dbutils.fs.head(f"{model_artifacts_path}/feature_columns.txt")
feature_columns = feature_columns_text.strip().split(',')

print(f"Number of features: {len(feature_columns)}")
print(f"Features: {feature_columns[:5]}...")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Latest Features

# COMMAND ----------

# Read Gold features table
features_df = spark.read.format("delta").load(gold_features_path)

# Get latest data for the symbol
latest_data = (
    features_df
    .filter(col("symbol") == symbol_to_predict)
    .orderBy(col("quote_datetime").desc())
    .limit(100)  # Get last 100 records for sequence
    .orderBy("quote_datetime")  # Re-order chronologically
    .toPandas()
)

print(f"Latest data shape: {latest_data.shape}")
print(f"Date range: {latest_data['quote_datetime'].min()} to {latest_data['quote_datetime'].max()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare Data for Prediction

# COMMAND ----------

def create_sequences(X, seq_length=10):
    """Create sequences for LSTM prediction"""
    X_seq = []
    for i in range(len(X) - seq_length + 1):
        X_seq.append(X[i:i+seq_length])
    return np.array(X_seq)

# Extract features
X_latest = latest_data[feature_columns].values

# Scale features
X_scaled = scaler_X.transform(X_latest)

# Create sequences
seq_length = 10
X_sequences = create_sequences(X_scaled, seq_length)

print(f"Sequences created: {X_sequences.shape}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Make Predictions

# COMMAND ----------

# Make predictions
predictions_scaled = model.predict(X_sequences)

# Inverse transform to get actual prices
predictions = scaler_y.inverse_transform(predictions_scaled)

print(f"Number of predictions: {len(predictions)}")
print(f"Sample predictions: {predictions[-5:].flatten()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Predictions DataFrame

# COMMAND ----------

# Create predictions dataframe
# Match predictions with corresponding timestamps
prediction_timestamps = latest_data['quote_datetime'].iloc[seq_length-1:].values
current_prices = latest_data['current_price'].iloc[seq_length-1:].values

predictions_df = pd.DataFrame({
    'symbol': symbol_to_predict,
    'prediction_timestamp': datetime.utcnow(),
    'quote_datetime': prediction_timestamps,
    'current_price': current_prices,
    'predicted_next_price': predictions.flatten(),
    'price_change_predicted': predictions.flatten() - current_prices,
    'price_change_pct_predicted': ((predictions.flatten() - current_prices) / current_prices) * 100,
    'model_name': model_name,
    'model_version': 'Production',
    'confidence_score': 0.85  # Placeholder - can be calculated from model uncertainty
})

# Add prediction direction
predictions_df['predicted_direction'] = predictions_df['price_change_predicted'].apply(
    lambda x: 'UP' if x > 0 else 'DOWN'
)

print("Predictions DataFrame:")
display(predictions_df.tail(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save Predictions to Gold Layer

# COMMAND ----------

# Convert to Spark DataFrame
predictions_spark = spark.createDataFrame(predictions_df)

# Write to Gold predictions table
(
    predictions_spark
    .write
    .format("delta")
    .mode("append")
    .partitionBy("symbol")
    .save(predictions_path)
)

print(f"✅ Predictions saved to: {predictions_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Register Predictions Table

# COMMAND ----------

# Create/update predictions table in metastore
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS stock_analytics.gold_ml_predictions
    USING DELTA
    LOCATION '{predictions_path}'
""")

spark.sql(f"""
    ALTER TABLE stock_analytics.gold_ml_predictions
    SET TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'description' = 'Real-time ML predictions for stock prices'
    )
""")

print("✅ Predictions table registered")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prediction Analysis

# COMMAND ----------

# Calculate prediction metrics
latest_predictions = predictions_df.tail(20)

avg_predicted_change = latest_predictions['price_change_pct_predicted'].mean()
bullish_signals = (latest_predictions['predicted_direction'] == 'UP').sum()
bearish_signals = (latest_predictions['predicted_direction'] == 'DOWN').sum()

print(f"📊 Prediction Summary (Last 20 predictions):")
print(f"   Average Predicted Change: {avg_predicted_change:.2f}%")
print(f"   Bullish Signals: {bullish_signals}")
print(f"   Bearish Signals: {bearish_signals}")
print(f"   Current Price: ${latest_predictions['current_price'].iloc[-1]:.2f}")
print(f"   Predicted Next Price: ${latest_predictions['predicted_next_price'].iloc[-1]:.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Visualize Predictions

# COMMAND ----------

import matplotlib.pyplot as plt
import seaborn as sns

# Plot actual vs predicted prices
plt.figure(figsize=(14, 6))

plt.subplot(1, 2, 1)
plt.plot(range(len(latest_predictions)), latest_predictions['current_price'], 
         label='Current Price', marker='o', linewidth=2)
plt.plot(range(len(latest_predictions)), latest_predictions['predicted_next_price'], 
         label='Predicted Next Price', marker='s', linewidth=2, linestyle='--')
plt.xlabel('Time Step')
plt.ylabel('Price ($)')
plt.title(f'{symbol_to_predict} - Actual vs Predicted Prices')
plt.legend()
plt.grid(True, alpha=0.3)

plt.subplot(1, 2, 2)
colors = ['green' if d == 'UP' else 'red' for d in latest_predictions['predicted_direction']]
plt.bar(range(len(latest_predictions)), latest_predictions['price_change_pct_predicted'], color=colors, alpha=0.6)
plt.xlabel('Time Step')
plt.ylabel('Predicted Change (%)')
plt.title(f'{symbol_to_predict} - Predicted Price Changes')
plt.axhline(y=0, color='black', linestyle='-', linewidth=0.5)
plt.grid(True, alpha=0.3)

plt.tight_layout()
display(plt.gcf())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Trading Signals

# COMMAND ----------

def generate_trading_signal(predictions_df, threshold=0.5):
    """
    Generate trading signals based on predictions
    
    Args:
        predictions_df: DataFrame with predictions
        threshold: Minimum predicted change % to generate signal
    
    Returns:
        Trading signal: BUY, SELL, or HOLD
    """
    latest_prediction = predictions_df.iloc[-1]
    predicted_change_pct = latest_prediction['price_change_pct_predicted']
    
    if predicted_change_pct > threshold:
        return "🟢 BUY", predicted_change_pct
    elif predicted_change_pct < -threshold:
        return "🔴 SELL", predicted_change_pct
    else:
        return "⚪ HOLD", predicted_change_pct

signal, change_pct = generate_trading_signal(predictions_df, threshold=0.3)

print(f"\n{'='*60}")
print(f"🤖 ML Trading Signal for {symbol_to_predict}")
print(f"{'='*60}")
print(f"Signal: {signal}")
print(f"Predicted Change: {change_pct:+.2f}%")
print(f"Current Price: ${predictions_df.iloc[-1]['current_price']:.2f}")
print(f"Predicted Next Price: ${predictions_df.iloc[-1]['predicted_next_price']:.2f}")
print(f"Timestamp: {datetime.utcnow()}")
print(f"{'='*60}\n")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Model Performance Tracking

# COMMAND ----------

# Compare previous predictions with actual outcomes
# This would require joining with actual subsequent prices

predictions_table = spark.read.format("delta").load(predictions_path)

# Get predictions from 1 hour ago
one_hour_ago = datetime.utcnow() - timedelta(hours=1)

old_predictions = (
    predictions_table
    .filter(col("symbol") == symbol_to_predict)
    .filter(col("prediction_timestamp") < one_hour_ago)
    .orderBy(col("prediction_timestamp").desc())
    .limit(100)
)

print(f"Historical predictions available: {old_predictions.count()}")

# Join with actual prices to calculate accuracy
# (This requires the actual price data to be available)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schedule for Real-time Predictions

# COMMAND ----------

# This notebook can be scheduled to run:
# - Every 5 minutes for real-time predictions
# - Using Databricks Jobs or Azure Data Factory

# Example: Create Databricks job
# - Job name: "Real-time Stock Predictions"
# - Schedule: Every 5 minutes
# - Cluster: Use existing cluster or job cluster
# - Notebook: This notebook
# - Parameters: symbol=AAPL (can be parameterized)

print("✅ Prediction pipeline complete!")
print(f"Next steps:")
print("1. Schedule this notebook to run every 5 minutes")
print("2. Connect Power BI to gold_ml_predictions table")
print("3. Set up alerts for trading signals")
