# Quick Start Guide - Azure Real-Time Stock Analytics

## 🚀 Get Started in 30 Minutes

This guide will help you get the basic pipeline running quickly.

## Prerequisites Checklist

- [ ] Azure account with active subscription
- [ ] Azure CLI installed (`az --version`)
- [ ] Python 3.9+ installed
- [ ] Finnhub API key (free tier: https://finnhub.io/register)
- [ ] Git installed

## Step 1: Clone Repository (2 min)

```bash
git clone <your-repo-url>
cd azure-realtime-stock-analytics
```

## Step 2: Set Up Azure Resources (10 min)

### Option A: Automated Setup (Recommended)

```bash
# Login to Azure
az login

# Run automated setup script
chmod +x deployment/setup_azure_infrastructure.sh
./deployment/setup_azure_infrastructure.sh
```

### Option B: Manual Setup

```bash
# Create resource group
az group create --name rg-stock-analytics --location eastus

# Create Event Hubs
az eventhubs namespace create \
  --name evhns-stock-stream \
  --resource-group rg-stock-analytics \
  --location eastus

az eventhubs eventhub create \
  --name stock-quotes \
  --namespace-name evhns-stock-stream \
  --resource-group rg-stock-analytics

# Create Storage Account
az storage account create \
  --name stgstockanalytics \
  --resource-group rg-stock-analytics \
  --location eastus \
  --sku Standard_LRS \
  --hierarchical-namespace true

# Create containers
for container in bronze silver gold checkpoints; do
  az storage container create \
    --name $container \
    --account-name stgstockanalytics
done

# Create Key Vault
az keyvault create \
  --name kv-stock-analytics \
  --resource-group rg-stock-analytics \
  --location eastus
```

## Step 3: Configure Secrets (3 min)

```bash
# Get Event Hubs connection string
EVENTHUB_CONN=$(az eventhubs namespace authorization-rule keys list \
  --resource-group rg-stock-analytics \
  --namespace-name evhns-stock-stream \
  --name RootManageSharedAccessKey \
  --query primaryConnectionString -o tsv)

# Store in Key Vault
az keyvault secret set \
  --vault-name kv-stock-analytics \
  --name eventhub-connection-string \
  --value "$EVENTHUB_CONN"

# Store Finnhub API key
az keyvault secret set \
  --vault-name kv-stock-analytics \
  --name finnhub-api-key \
  --value "YOUR_FINNHUB_API_KEY"
```

## Step 4: Set Up Databricks (5 min)

```bash
# Create Databricks workspace
az databricks workspace create \
  --resource-group rg-stock-analytics \
  --name dbw-stock-analytics \
  --location eastus \
  --sku premium
```

Then in Databricks UI:
1. Go to Compute → Create Cluster
2. Name: `stock-analytics-cluster`
3. Runtime: `13.3 LTS ML`
4. Node type: `Standard_DS3_v2`
5. Workers: `2-8` (autoscale)
6. Create cluster

## Step 5: Run Producer Locally (5 min)

```bash
# Navigate to producer directory
cd producer/

# Install dependencies
pip install -r requirements.txt

# Set environment variables
export FINNHUB_API_KEY="your-api-key"
export EVENTHUB_CONNECTION_STRING="your-connection-string"
export EVENTHUB_NAME="stock-quotes"
export STOCK_SYMBOLS="AAPL,MSFT,GOOGL"

# Run producer
python event_hub_producer.py
```

You should see output like:
```
2024-01-31 10:00:00 - Sent data for AAPL - Price: $182.45
2024-01-31 10:00:01 - Sent data for MSFT - Price: $398.21
```

## Step 6: Import Databricks Notebooks (3 min)

In Databricks workspace:

1. Go to Workspace → Create → Import
2. Import files from `/databricks/` folder:
   - `bronze/01_ingest_bronze.py`
   - `silver/02_transform_silver.py`
   - `gold/05_gold_features.py`
   - `ml/06_train_model.py`

## Step 7: Configure Databricks Mounts (2 min)

Run this in Databricks notebook:

```python
# Get storage account key
storage_key = dbutils.secrets.get(scope="stock-analytics", key="storage-account-key")

# Mount bronze
dbutils.fs.mount(
  source = "wasbs://bronze@stgstockanalytics.blob.core.windows.net",
  mount_point = "/mnt/bronze",
  extra_configs = {"fs.azure.account.key.stgstockanalytics.blob.core.windows.net": storage_key}
)

# Repeat for silver and gold
```

## Step 8: Run Bronze Ingestion

1. Open `01_ingest_bronze.py` notebook
2. Attach to your cluster
3. Run all cells
4. Verify data is streaming: Check `/mnt/bronze/stock_quotes`

## Step 9: Run Silver & Gold Transformations

1. Run `02_transform_silver.py` → Creates cleaned data
2. Run `05_gold_features.py` → Creates ML features

## Step 10: Train ML Model

1. Open `06_train_model.py`
2. Run all cells
3. Check MLflow for model tracking

## 🎉 Success Criteria

You should now have:
- ✅ Live stock data streaming to Event Hubs
- ✅ Bronze table with raw data
- ✅ Silver table with cleaned data
- ✅ Gold table with ML features
- ✅ Trained ML models in MLflow

## Next Steps

1. **Set up Power BI**: Connect to Gold tables
2. **Deploy Producer**: Move to Azure Container Instance
3. **Automate with ADF**: Schedule pipeline runs
4. **Real-time Predictions**: Deploy ML model as endpoint

## Troubleshooting

### Producer not sending data
```bash
# Check Event Hubs metrics
az monitor metrics list \
  --resource /subscriptions/{sub-id}/resourceGroups/rg-stock-analytics/providers/Microsoft.EventHub/namespaces/evhns-stock-stream \
  --metric IncomingMessages
```

### Databricks connection issues
- Verify Key Vault access policies
- Check cluster logs in Databricks UI
- Ensure storage account key is correct

### No data in Bronze
- Verify Event Hubs consumer group exists
- Check checkpoint location permissions
- Review streaming query status

## Cost Estimate (Per Day)

- Event Hubs Standard: ~$0.03/hr = $0.72/day
- Storage (10 GB): ~$0.02/day
- Databricks (8 hours): ~$2.40/day
- **Total: ~$3.15/day**

💡 **Tip**: Stop Databricks cluster when not in use to save costs!

## Support

- Documentation: See `SETUP_GUIDE.md`
- Issues: GitHub issues
- Azure Docs: https://docs.microsoft.com/azure

---

Happy analyzing! 📈
