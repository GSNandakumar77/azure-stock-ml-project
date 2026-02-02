# Databricks notebook source
# MAGIC %md
# MAGIC # ML Model Training - Stock Price Prediction
# MAGIC 
# MAGIC This notebook trains multiple models:
# MAGIC 1. LSTM (Long Short-Term Memory) for sequence prediction
# MAGIC 2. Prophet for time series forecasting
# MAGIC 3. Random Forest for price direction classification
# MAGIC 
# MAGIC All models are logged to MLflow

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration & Imports

# COMMAND ----------

import pandas as pd
import numpy as np
import mlflow
import mlflow.sklearn
import mlflow.keras
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import MinMaxScaler, StandardScaler
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, classification_report
import tensorflow as tf
from tensorflow import keras
from tensorflow.keras.models import Sequential
from tensorflow.keras.layers import LSTM, Dense, Dropout
from tensorflow.keras.callbacks import EarlyStopping, ModelCheckpoint
from prophet import Prophet
import matplotlib.pyplot as plt
import seaborn as sns

# Set random seeds for reproducibility
np.random.seed(42)
tf.random.set_seed(42)

# MLflow settings
mlflow.set_experiment("/stock-prediction-models")

# Storage paths
gold_features_path = "/mnt/gold/ml_features"
model_artifacts_path = "/mnt/gold/model_artifacts"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Data

# COMMAND ----------

# Read Gold ML features
features_df = spark.read.format("delta").load(gold_features_path)

# Convert to Pandas for ML training
# Filter for a specific symbol or use all
# For demo, let's use AAPL
symbol_to_train = "AAPL"

df_pandas = (
    features_df
    .filter(col("symbol") == symbol_to_train)
    .orderBy("quote_datetime")
    .toPandas()
)

print(f"Training data shape: {df_pandas.shape}")
print(f"Date range: {df_pandas['quote_date'].min()} to {df_pandas['quote_date'].max()}")
print(f"\nFirst few rows:")
display(df_pandas.head())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Preparation

# COMMAND ----------

# Define feature columns
feature_columns = [
    'current_price', 'open', 'high', 'low', 'previous_close',
    'sma_7', 'sma_14', 'sma_30', 'sma_60',
    'volatility_7', 'volatility_14', 'volatility_30',
    'atr_14', 'roc_1', 'roc_7', 'roc_14', 'rsi_14',
    'macd_line', 'signal_line', 'macd_histogram',
    'bb_upper', 'bb_middle', 'bb_lower', 'bb_width', 'bb_position',
    'price_lag_1', 'price_lag_2', 'price_lag_3', 'price_lag_5', 'price_lag_7',
    'rolling_max_7', 'rolling_min_7', 'distance_from_high_7', 'distance_from_low_7',
    'hour', 'day_of_week', 'month'
]

# Target variables
target_regression = 'price_next'  # For LSTM and Prophet
target_classification = 'price_direction'  # For Random Forest

# Remove any rows with NaN
df_clean = df_pandas[feature_columns + [target_regression, target_classification, 'quote_datetime']].dropna()

print(f"Clean data shape: {df_clean.shape}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Model 1: Random Forest (Price Direction Classification)

# COMMAND ----------

# Prepare data for classification
X_class = df_clean[feature_columns]
y_class = df_clean[target_classification]

# Train-test split (80-20)
X_train_class, X_test_class, y_train_class, y_test_class = train_test_split(
    X_class, y_class, test_size=0.2, shuffle=False  # Don't shuffle for time series
)

print(f"Training set: {X_train_class.shape}, Test set: {X_test_class.shape}")

# Scale features
scaler_class = StandardScaler()
X_train_scaled = scaler_class.fit_transform(X_train_class)
X_test_scaled = scaler_class.transform(X_test_class)

# Train Random Forest
with mlflow.start_run(run_name=f"RandomForest_{symbol_to_train}_Direction"):
    
    # Log parameters
    params = {
        'n_estimators': 200,
        'max_depth': 15,
        'min_samples_split': 10,
        'min_samples_leaf': 4,
        'random_state': 42
    }
    mlflow.log_params(params)
    
    # Train model
    rf_model = RandomForestClassifier(**params)
    rf_model.fit(X_train_scaled, y_train_class)
    
    # Predictions
    y_pred_train = rf_model.predict(X_train_scaled)
    y_pred_test = rf_model.predict(X_test_scaled)
    
    # Metrics
    train_accuracy = accuracy_score(y_train_class, y_pred_train)
    test_accuracy = accuracy_score(y_test_class, y_pred_test)
    test_precision = precision_score(y_test_class, y_pred_test)
    test_recall = recall_score(y_test_class, y_pred_test)
    test_f1 = f1_score(y_test_class, y_pred_test)
    
    # Log metrics
    mlflow.log_metric("train_accuracy", train_accuracy)
    mlflow.log_metric("test_accuracy", test_accuracy)
    mlflow.log_metric("test_precision", test_precision)
    mlflow.log_metric("test_recall", test_recall)
    mlflow.log_metric("test_f1", test_f1)
    
    # Log model
    mlflow.sklearn.log_model(rf_model, "random_forest_model")
    
    print(f"Random Forest Results:")
    print(f"Train Accuracy: {train_accuracy:.4f}")
    print(f"Test Accuracy: {test_accuracy:.4f}")
    print(f"Test Precision: {test_precision:.4f}")
    print(f"Test Recall: {test_recall:.4f}")
    print(f"Test F1: {test_f1:.4f}")
    print(f"\nClassification Report:")
    print(classification_report(y_test_class, y_pred_test))
    
    # Feature importance
    feature_importance = pd.DataFrame({
        'feature': feature_columns,
        'importance': rf_model.feature_importances_
    }).sort_values('importance', ascending=False)
    
    print(f"\nTop 10 Important Features:")
    print(feature_importance.head(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Model 2: LSTM (Price Regression)

# COMMAND ----------

# Prepare data for LSTM
X_lstm = df_clean[feature_columns].values
y_lstm = df_clean[target_regression].values

# Scale data
scaler_X = MinMaxScaler()
scaler_y = MinMaxScaler()

X_lstm_scaled = scaler_X.fit_transform(X_lstm)
y_lstm_scaled = scaler_y.fit_transform(y_lstm.reshape(-1, 1))

# Create sequences for LSTM
def create_sequences(X, y, seq_length=10):
    X_seq, y_seq = [], []
    for i in range(len(X) - seq_length):
        X_seq.append(X[i:i+seq_length])
        y_seq.append(y[i+seq_length])
    return np.array(X_seq), np.array(y_seq)

seq_length = 10
X_sequences, y_sequences = create_sequences(X_lstm_scaled, y_lstm_scaled, seq_length)

# Train-test split
train_size = int(0.8 * len(X_sequences))
X_train_lstm = X_sequences[:train_size]
X_test_lstm = X_sequences[train_size:]
y_train_lstm = y_sequences[:train_size]
y_test_lstm = y_sequences[train_size:]

print(f"LSTM Training shape: {X_train_lstm.shape}")
print(f"LSTM Test shape: {X_test_lstm.shape}")

# Build LSTM model
with mlflow.start_run(run_name=f"LSTM_{symbol_to_train}_Price"):
    
    # Model architecture
    model = Sequential([
        LSTM(128, activation='relu', return_sequences=True, input_shape=(seq_length, len(feature_columns))),
        Dropout(0.2),
        LSTM(64, activation='relu', return_sequences=True),
        Dropout(0.2),
        LSTM(32, activation='relu'),
        Dropout(0.2),
        Dense(16, activation='relu'),
        Dense(1)
    ])
    
    # Compile model
    model.compile(optimizer='adam', loss='mse', metrics=['mae'])
    
    # Log model parameters
    mlflow.log_param("seq_length", seq_length)
    mlflow.log_param("lstm_units", "128-64-32")
    mlflow.log_param("dropout", 0.2)
    mlflow.log_param("optimizer", "adam")
    
    # Early stopping
    early_stop = EarlyStopping(monitor='val_loss', patience=10, restore_best_weights=True)
    
    # Train model
    history = model.fit(
        X_train_lstm, y_train_lstm,
        epochs=100,
        batch_size=32,
        validation_split=0.1,
        callbacks=[early_stop],
        verbose=1
    )
    
    # Evaluate
    train_loss, train_mae = model.evaluate(X_train_lstm, y_train_lstm, verbose=0)
    test_loss, test_mae = model.evaluate(X_test_lstm, y_test_lstm, verbose=0)
    
    # Log metrics
    mlflow.log_metric("train_loss", train_loss)
    mlflow.log_metric("train_mae", train_mae)
    mlflow.log_metric("test_loss", test_loss)
    mlflow.log_metric("test_mae", test_mae)
    
    # Make predictions
    y_pred_train_scaled = model.predict(X_train_lstm)
    y_pred_test_scaled = model.predict(X_test_lstm)
    
    # Inverse transform to get actual prices
    y_pred_train = scaler_y.inverse_transform(y_pred_train_scaled)
    y_pred_test = scaler_y.inverse_transform(y_pred_test_scaled)
    y_train_actual = scaler_y.inverse_transform(y_train_lstm)
    y_test_actual = scaler_y.inverse_transform(y_test_lstm)
    
    # Calculate RMSE and MAPE
    train_rmse = np.sqrt(np.mean((y_train_actual - y_pred_train) ** 2))
    test_rmse = np.sqrt(np.mean((y_test_actual - y_pred_test) ** 2))
    test_mape = np.mean(np.abs((y_test_actual - y_pred_test) / y_test_actual)) * 100
    
    mlflow.log_metric("train_rmse", train_rmse)
    mlflow.log_metric("test_rmse", test_rmse)
    mlflow.log_metric("test_mape", test_mape)
    
    # Log model
    mlflow.keras.log_model(model, "lstm_model")
    
    print(f"\nLSTM Results:")
    print(f"Train RMSE: ${train_rmse:.2f}")
    print(f"Test RMSE: ${test_rmse:.2f}")
    print(f"Test MAPE: {test_mape:.2f}%")
    print(f"Test MAE: ${test_mae:.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Model 3: Prophet (Time Series Forecasting)

# COMMAND ----------

# Prepare data for Prophet
prophet_df = df_clean[['quote_datetime', 'current_price']].copy()
prophet_df.columns = ['ds', 'y']
prophet_df = prophet_df.sort_values('ds').reset_index(drop=True)

# Train-test split
train_size_prophet = int(0.8 * len(prophet_df))
prophet_train = prophet_df[:train_size_prophet]
prophet_test = prophet_df[train_size_prophet:]

print(f"Prophet training data: {len(prophet_train)} rows")
print(f"Prophet test data: {len(prophet_test)} rows")

# Train Prophet model
with mlflow.start_run(run_name=f"Prophet_{symbol_to_train}_Forecast"):
    
    # Initialize and train model
    prophet_model = Prophet(
        changepoint_prior_scale=0.05,
        seasonality_prior_scale=10,
        daily_seasonality=True,
        weekly_seasonality=True,
        yearly_seasonality=False
    )
    
    # Log parameters
    mlflow.log_param("changepoint_prior_scale", 0.05)
    mlflow.log_param("seasonality_prior_scale", 10)
    mlflow.log_param("daily_seasonality", True)
    
    # Fit model
    prophet_model.fit(prophet_train)
    
    # Make predictions on test set
    future = prophet_model.make_future_dataframe(periods=len(prophet_test), freq='5min')
    forecast = prophet_model.predict(future)
    
    # Get predictions for test period
    forecast_test = forecast.iloc[train_size_prophet:][['ds', 'yhat', 'yhat_lower', 'yhat_upper']]
    forecast_test = forecast_test.merge(prophet_test, on='ds', how='inner')
    
    # Calculate metrics
    prophet_mae = np.mean(np.abs(forecast_test['y'] - forecast_test['yhat']))
    prophet_rmse = np.sqrt(np.mean((forecast_test['y'] - forecast_test['yhat']) ** 2))
    prophet_mape = np.mean(np.abs((forecast_test['y'] - forecast_test['yhat']) / forecast_test['y'])) * 100
    
    # Log metrics
    mlflow.log_metric("prophet_mae", prophet_mae)
    mlflow.log_metric("prophet_rmse", prophet_rmse)
    mlflow.log_metric("prophet_mape", prophet_mape)
    
    # Log model (using pickle)
    import pickle
    with open("/tmp/prophet_model.pkl", "wb") as f:
        pickle.dump(prophet_model, f)
    mlflow.log_artifact("/tmp/prophet_model.pkl")
    
    print(f"\nProphet Results:")
    print(f"MAE: ${prophet_mae:.2f}")
    print(f"RMSE: ${prophet_rmse:.2f}")
    print(f"MAPE: {prophet_mape:.2f}%")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Model Comparison

# COMMAND ----------

# Compare all models
model_comparison = pd.DataFrame({
    'Model': ['Random Forest', 'LSTM', 'Prophet'],
    'Task': ['Classification', 'Regression', 'Forecasting'],
    'Metric': ['Accuracy', 'RMSE', 'RMSE'],
    'Value': [test_accuracy, test_rmse, prophet_rmse]
})

print("Model Comparison:")
display(model_comparison)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Register Best Model

# COMMAND ----------

# Register the best performing model to Model Registry
# Let's register LSTM as it's good for real-time predictions

model_name = f"stock_price_predictor_{symbol_to_train}"

# Get the latest LSTM run
lstm_runs = mlflow.search_runs(
    filter_string=f"tags.mlflow.runName LIKE 'LSTM_{symbol_to_train}%'",
    order_by=["start_time DESC"],
    max_results=1
)

if len(lstm_runs) > 0:
    lstm_run_id = lstm_runs.iloc[0]['run_id']
    
    # Register model
    model_uri = f"runs:/{lstm_run_id}/lstm_model"
    registered_model = mlflow.register_model(model_uri, model_name)
    
    print(f"Model registered: {model_name}")
    print(f"Version: {registered_model.version}")
    
    # Transition to Production
    client = mlflow.tracking.MlflowClient()
    client.transition_model_version_stage(
        name=model_name,
        version=registered_model.version,
        stage="Production"
    )
    
    print(f"Model transitioned to Production stage")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save Model Artifacts

# COMMAND ----------

# Save scalers and other artifacts for deployment
import joblib

# Create artifacts directory
dbutils.fs.mkdirs(model_artifacts_path)

# Save scalers
joblib.dump(scaler_X, '/tmp/scaler_X.pkl')
joblib.dump(scaler_y, '/tmp/scaler_y.pkl')

# Copy to ADLS
dbutils.fs.cp('file:/tmp/scaler_X.pkl', f'{model_artifacts_path}/scaler_X.pkl')
dbutils.fs.cp('file:/tmp/scaler_y.pkl', f'{model_artifacts_path}/scaler_y.pkl')

# Save feature columns
with open('/tmp/feature_columns.txt', 'w') as f:
    f.write(','.join(feature_columns))
    
dbutils.fs.cp('file:/tmp/feature_columns.txt', f'{model_artifacts_path}/feature_columns.txt')

print(f"Model artifacts saved to: {model_artifacts_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusion

# MAGIC 
# MAGIC Models trained successfully:
# MAGIC 1. **Random Forest**: Price direction classification
# MAGIC 2. **LSTM**: Next price prediction
# MAGIC 3. **Prophet**: Time series forecasting
# MAGIC 
# MAGIC All models logged to MLflow and best model registered for deployment
