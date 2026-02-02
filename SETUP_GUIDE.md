# Complete Setup Guide - Azure Real-Time Stock Analytics Pipeline

## 📋 Table of Contents
1. [Azure Infrastructure Setup](#phase-1-azure-infrastructure)
2. [Event Hubs Configuration](#phase-2-event-hubs-setup)
3. [Producer Deployment](#phase-3-producer-deployment)
4. [Databricks Setup](#phase-4-databricks-configuration)
5. [Bronze Layer](#phase-5-bronze-layer)
6. [Silver & Gold Layers](#phase-6-silver-gold-layers)
7. [ML Model Development](#phase-7-ml-models)
8. [Real-time Predictions](#phase-8-predictions)
9. [Power BI Dashboard](#phase-9-power-bi)

---

## Phase 1: Azure Infrastructure Setup

### Step 1.1: Create Resource Group
```bash
# Login to Azure
az login

# Create resource group
az group create \
  --name rg-stock-analytics \
  --location eastus
```

### Step 1.2: Create Azure Data Lake Storage Gen2
```bash
# Create storage account with hierarchical namespace
az storage account create \
  --name stgstockanalytics \
  --resource-group rg-stock-analytics \
  --location eastus \
  --sku Standard_LRS \
  --kind StorageV2 \
  --hierarchical-namespace true

# Create containers
az storage container create \
  --name bronze \
  --account-name stgstockanalytics

az storage container create \
  --name silver \
  --account-name stgstockanalytics

az storage container create \
  --name gold \
  --account-name stgstockanalytics

az storage container create \
  --name checkpoints \
  --account-name stgstockanalytics
```

### Step 1.3: Create Event Hubs Namespace
```bash
# Create Event Hubs namespace
az eventhubs namespace create \
  --name evhns-stock-stream \
  --resource-group rg-stock-analytics \
  --location eastus \
  --sku Standard \
  --enable-kafka true

# Create Event Hub (topic)
az eventhubs eventhub create \
  --name stock-quotes \
  --namespace-name evhns-stock-stream \
  --resource-group rg-stock-analytics \
  --partition-count 4 \
  --message-retention 1
```

### Step 1.4: Create Azure Key Vault
```bash
# Create Key Vault
az keyvault create \
  --name kv-stock-analytics \
  --resource-group rg-stock-analytics \
  --location eastus

# Store secrets
az keyvault secret set \
  --vault-name kv-stock-analytics \
  --name finnhub-api-key \
  --value "YOUR_FINNHUB_API_KEY"

az keyvault secret set \
  --vault-name kv-stock-analytics \
  --name eventhub-connection-string \
  --value "EVENTHUB_CONNECTION_STRING"
```

### Step 1.5: Create Databricks Workspace
```bash
# Create Databricks workspace (Premium for ML features)
az databricks workspace create \
  --resource-group rg-stock-analytics \
  --name dbw-stock-analytics \
  --location eastus \
  --sku premium
```

### Step 1.6: Create Azure Machine Learning Workspace
```bash
# Create AML workspace
az ml workspace create \
  --name aml-stock-analytics \
  --resource-group rg-stock-analytics \
  --location eastus
```

---

## Phase 2: Event Hubs Setup

### Step 2.1: Get Connection String
```bash
# Get Event Hubs connection string
az eventhubs namespace authorization-rule keys list \
  --resource-group rg-stock-analytics \
  --namespace-name evhns-stock-stream \
  --name RootManageSharedAccessKey \
  --query primaryConnectionString \
  --output tsv
```

### Step 2.2: Configure Consumer Group
```bash
# Create consumer group for Databricks
az eventhubs eventhub consumer-group create \
  --eventhub-name stock-quotes \
  --namespace-name evhns-stock-stream \
  --resource-group rg-stock-analytics \
  --name databricks-consumer
```

---

## Phase 3: Producer Deployment

### Step 3.1: Local Testing
```bash
# Install dependencies
cd producer/
pip install -r requirements.txt

# Set environment variables
export FINNHUB_API_KEY="your_api_key"
export EVENTHUB_CONNECTION_STRING="your_connection_string"
export EVENTHUB_NAME="stock-quotes"

# Run producer
python event_hub_producer.py
```

### Step 3.2: Deploy to Azure Container Instances
```bash
# Build Docker image
docker build -t stock-producer:latest .

# Push to Azure Container Registry
az acr create \
  --resource-group rg-stock-analytics \
  --name acrstockanalytics \
  --sku Basic

az acr login --name acrstockanalytics

docker tag stock-producer:latest acrstockanalytics.azurecr.io/stock-producer:latest
docker push acrstockanalytics.azurecr.io/stock-producer:latest

# Deploy to ACI
az container create \
  --resource-group rg-stock-analytics \
  --name aci-stock-producer \
  --image acrstockanalytics.azurecr.io/stock-producer:latest \
  --cpu 1 \
  --memory 1 \
  --registry-login-server acrstockanalytics.azurecr.io \
  --registry-username $(az acr credential show --name acrstockanalytics --query username -o tsv) \
  --registry-password $(az acr credential show --name acrstockanalytics --query passwords[0].value -o tsv) \
  --environment-variables \
    FINNHUB_API_KEY="your_key" \
    EVENTHUB_CONNECTION_STRING="your_conn_string" \
    EVENTHUB_NAME="stock-quotes"
```

---

## Phase 4: Databricks Configuration

### Step 4.1: Create Databricks Cluster
```
Cluster Configuration:
- Cluster Mode: Standard
- Databricks Runtime: 13.3 LTS ML (includes MLflow, scikit-learn, TensorFlow)
- Worker Type: Standard_DS3_v2
- Workers: 2-8 (autoscaling)
- Driver Type: Standard_DS3_v2
- Auto Termination: 30 minutes
```

### Step 4.2: Install Libraries
```python
# Install on cluster
# Go to Cluster → Libraries → Install New

# PyPI packages:
- azure-eventhub
- azure-storage-file-datalake
- azure-identity
- finnhub-python
- prophet
- ta (technical analysis)
- tensorflow
- keras
```

### Step 4.3: Configure Databricks Secrets
```bash
# Create secret scope (use Databricks CLI)
databricks secrets create-scope --scope stock-analytics

# Add secrets
databricks secrets put --scope stock-analytics --key finnhub-api-key
databricks secrets put --scope stock-analytics --key eventhub-connection-string
databricks secrets put --scope stock-analytics --key storage-account-key
```

### Step 4.4: Mount ADLS to Databricks
```python
# Run this in Databricks notebook
configs = {
  "fs.azure.account.auth.type": "OAuth",
  "fs.azure.account.oauth.provider.type": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
  "fs.azure.account.oauth2.client.id": "<application-id>",
  "fs.azure.account.oauth2.client.secret": dbutils.secrets.get(scope="stock-analytics", key="client-secret"),
  "fs.azure.account.oauth2.client.endpoint": "https://login.microsoftonline.com/<directory-id>/oauth2/token"
}

# Mount bronze
dbutils.fs.mount(
  source = "abfss://bronze@stgstockanalytics.dfs.core.windows.net/",
  mount_point = "/mnt/bronze",
  extra_configs = configs
)

# Mount silver
dbutils.fs.mount(
  source = "abfss://silver@stgstockanalytics.dfs.core.windows.net/",
  mount_point = "/mnt/silver",
  extra_configs = configs
)

# Mount gold
dbutils.fs.mount(
  source = "abfss://gold@stgstockanalytics.dfs.core.windows.net/",
  mount_point = "/mnt/gold",
  extra_configs = configs
)
```

---

## Phase 5: Bronze Layer - Streaming Ingestion

### Run the Bronze notebook:
- File: `databricks/bronze/01_ingest_bronze.py`
- Set up as streaming job
- Configure checkpoint location: `/mnt/checkpoints/bronze`

### Verify Bronze Data
```python
# Check data
display(spark.read.format("delta").load("/mnt/bronze/stock_quotes"))
```

---

## Phase 6: Silver & Gold Layers

### Step 6.1: Silver Layer Transformation
- Run: `databricks/silver/02_transform_silver.py`
- Schedule: Every 5 minutes
- Creates cleaned, validated data with proper typing

### Step 6.2: Gold Layer Analytics
- Run in sequence:
  - `databricks/gold/03_gold_candlestick.py` (Candlestick charts)
  - `databricks/gold/04_gold_kpi.py` (KPI metrics)
  - `databricks/gold/05_gold_features.py` (ML features)

### Step 6.3: Verify Data Quality
```python
# Check Silver layer
silver_df = spark.read.format("delta").load("/mnt/silver/stock_quotes_clean")
print(f"Silver count: {silver_df.count()}")
display(silver_df.summary())

# Check Gold layer
gold_df = spark.read.format("delta").load("/mnt/gold/kpi_metrics")
display(gold_df)
```

---

## Phase 7: ML Model Development

### Step 7.1: Feature Engineering
- Run: `databricks/ml/05_gold_features.py`
- Creates technical indicators, lag features, rolling statistics

### Step 7.2: Train Models
```python
# Run: databricks/ml/06_train_model.py
# This will:
# - Train LSTM model for price prediction
# - Train Prophet model for forecasting
# - Log models to MLflow
# - Register best model
```

### Step 7.3: Deploy Model
```python
# Register model in MLflow
# Transition to "Production" stage
# Create serving endpoint in Databricks Model Serving
```

---

## Phase 8: Real-time Predictions

### Run prediction pipeline:
- File: `databricks/ml/07_predict_realtime.py`
- Reads from Gold layer
- Makes predictions using registered model
- Writes predictions back to Gold layer

---

## Phase 9: Power BI Dashboard

### Step 9.1: Connect Power BI to Databricks
1. Open Power BI Desktop
2. Get Data → Azure → Azure Databricks
3. Server Hostname: `<databricks-instance>.azuredatabricks.net`
4. HTTP Path: Get from cluster → Advanced Options → JDBC/ODBC
5. Authenticate using Azure AD or PAT

### Step 9.2: Import Gold Tables
```
Tables to import:
- gold.kpi_metrics
- gold.candlestick_data
- gold.ml_predictions
- gold.technical_indicators
```

### Step 9.3: Create Visuals
- Candlestick chart (custom visual)
- KPI cards (current price, change %, volume)
- Line chart (price predictions)
- Table (top gainers/losers)
- Gauge charts (RSI, volume indicators)

---

## 🔄 Automation with Azure Data Factory

### Create ADF Pipeline
1. Create linked services for Event Hubs, ADLS, Databricks
2. Create pipeline with Databricks notebook activities
3. Set up triggers (schedule or tumbling window)
4. Monitor runs in ADF UI

---

## 📊 Monitoring & Troubleshooting

### Check Event Hubs Metrics
```bash
az monitor metrics list \
  --resource /subscriptions/{sub-id}/resourceGroups/rg-stock-analytics/providers/Microsoft.EventHub/namespaces/evhns-stock-stream \
  --metric IncomingMessages
```

### Check Databricks Logs
- Cluster Event Log
- Notebook revision history
- Spark UI for job details

### Monitor ML Models
- MLflow UI in Databricks
- Model accuracy metrics
- Prediction latency

---

## 💡 Best Practices

1. **Use Delta Lake**: Enables ACID transactions, time travel
2. **Partition Data**: Partition by date for better query performance
3. **Optimize Tables**: Run `OPTIMIZE` and `VACUUM` regularly
4. **Monitor Costs**: Set up Azure Cost Management alerts
5. **Version Control**: Use Git integration in Databricks
6. **Testing**: Test transformations on sample data first
7. **Incremental Processing**: Use checkpointing for streaming jobs

---

## 🚀 Next Steps

1. Implement CI/CD with Azure DevOps
2. Add more ML models (sentiment analysis, portfolio optimization)
3. Set up alerting for anomalies
4. Create automated retraining pipeline
5. Expand to more stock symbols
6. Add real-time news sentiment analysis

---

## 📚 Additional Resources

- [Azure Databricks Documentation](https://docs.microsoft.com/en-us/azure/databricks/)
- [Delta Lake Guide](https://docs.delta.io/latest/index.html)
- [MLflow Documentation](https://mlflow.org/docs/latest/index.html)
- [Finnhub API Docs](https://finnhub.io/docs/api)
