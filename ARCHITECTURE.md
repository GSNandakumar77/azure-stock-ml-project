# Azure Real-Time Stock Analytics - Architecture & Implementation Notes

## 🏗️ Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          DATA INGESTION LAYER                            │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                           │
│  Finnhub API  ──→  Python Producer  ──→  Azure Event Hubs (Kafka)       │
│  (REST API)        (Docker/ACI)          (4 Partitions, 1-day retention) │
│                                                                           │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ↓
┌─────────────────────────────────────────────────────────────────────────┐
│                         BRONZE LAYER (Raw Data)                          │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                           │
│  Databricks Streaming  ──→  Delta Lake (ADLS Gen2)                      │
│  - Reads from Event Hubs      - Partitioned by date & symbol             │
│  - Checkpointing enabled      - Raw JSON data stored                     │
│  - Auto-scaling cluster       - ACID transactions                        │
│                                                                           │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ↓
┌─────────────────────────────────────────────────────────────────────────┐
│                    SILVER LAYER (Cleaned Data)                           │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                           │
│  Databricks Batch/Stream  ──→  Delta Lake (ADLS Gen2)                   │
│  - Data validation              - Deduplicated records                   │
│  - Type conversions             - Quality flags added                    │
│  - Outlier detection            - Optimized for queries                  │
│  - Business rules applied       - Z-ORDER by symbol                      │
│                                                                           │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ↓
┌─────────────────────────────────────────────────────────────────────────┐
│                      GOLD LAYER (Analytics-Ready)                        │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                           │
│  Feature Engineering:                                                     │
│  ├─ Technical Indicators (SMA, EMA, RSI, MACD, Bollinger Bands)         │
│  ├─ Rolling Statistics (volatility, ATR, min/max)                       │
│  ├─ Lag Features (price_lag_1, price_lag_7, etc.)                       │
│  ├─ Time Features (hour, day_of_week, month)                            │
│  └─ Target Variables (price_next, price_direction)                      │
│                                                                           │
│  Analytics Tables:                                                        │
│  ├─ KPI Metrics (current metrics, trends)                               │
│  ├─ Candlestick Data (OHLC for charts)                                  │
│  ├─ ML Features (model-ready dataset)                                   │
│  └─ ML Predictions (real-time forecasts)                                │
│                                                                           │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ↓
┌─────────────────────────────────────────────────────────────────────────┐
│                          ML/AI LAYER                                     │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                           │
│  Model Training (Batch):                                                 │
│  ├─ LSTM Neural Network (TensorFlow/Keras)                              │
│  │  └─ Predicts next price based on sequence of features                │
│  ├─ Prophet (Facebook)                                                   │
│  │  └─ Time series forecasting with seasonality                         │
│  └─ Random Forest (Scikit-learn)                                        │
│     └─ Classifies price direction (up/down)                             │
│                                                                           │
│  MLflow Tracking:                                                        │
│  ├─ Experiment tracking & versioning                                    │
│  ├─ Model registry (Development → Staging → Production)                 │
│  └─ Metrics logging (RMSE, MAE, Accuracy)                               │
│                                                                           │
│  Real-time Inference:                                                    │
│  ├─ Scheduled predictions every 5 minutes                               │
│  ├─ Model serving via Databricks                                        │
│  └─ Predictions written back to Gold layer                              │
│                                                                           │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ↓
┌─────────────────────────────────────────────────────────────────────────┐
│                       VISUALIZATION LAYER                                │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                           │
│  Power BI Dashboard:                                                     │
│  ├─ Real-time price charts                                              │
│  ├─ Candlestick visualizations                                          │
│  ├─ KPI cards (price, volume, change%)                                  │
│  ├─ ML prediction trends                                                │
│  ├─ Technical indicator gauges (RSI, MACD)                              │
│  └─ Trading signals alerts                                              │
│                                                                           │
└─────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────┐
│                      ORCHESTRATION & MONITORING                          │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                           │
│  Azure Data Factory:              Azure Monitor:                         │
│  ├─ Schedule Bronze ingestion     ├─ Event Hubs metrics                 │
│  ├─ Trigger Silver/Gold jobs      ├─ Databricks cluster health          │
│  └─ Coordinate ML training        ├─ Storage account usage              │
│                                    └─ Cost tracking                      │
│  Azure Key Vault:                                                        │
│  └─ Secrets management            MLflow:                               │
│                                    └─ Model performance tracking         │
│                                                                           │
└─────────────────────────────────────────────────────────────────────────┘
```

## 📊 Data Flow Details

### 1. Ingestion Pipeline (Event Hubs → Bronze)
- **Frequency**: Real-time streaming (5-second intervals)
- **Volume**: ~10 symbols × 12 events/min = 120 events/min = ~170K events/day
- **Format**: JSON messages with stock quotes
- **Throughput**: ~1-2 MB/hour
- **Retention**: 1 day in Event Hubs, permanent in Delta Lake

### 2. Bronze → Silver Transformation
- **Type**: Batch or micro-batch streaming
- **Frequency**: Every 5 minutes or continuous stream
- **Operations**:
  - Deduplication (by symbol + timestamp)
  - Data validation (price > 0, high >= low)
  - Type conversion (Unix timestamp → datetime)
  - Quality scoring (outlier detection)
  - NULL handling
- **Output**: Partitioned by date and symbol

### 3. Silver → Gold Transformation
- **Type**: Batch processing
- **Frequency**: Every 5-15 minutes
- **Operations**:
  - Calculate 30+ technical indicators
  - Generate lag features (1, 2, 3, 5, 7, 14 periods)
  - Rolling window calculations (7, 14, 30, 60 periods)
  - Time-based feature extraction
  - Target variable creation
- **Output**: Multiple Gold tables (KPIs, candlestick, ML features)

### 4. ML Training Pipeline
- **Type**: Scheduled batch job
- **Frequency**: Daily or weekly
- **Steps**:
  1. Read Gold ML features
  2. Split data (80% train, 20% test)
  3. Train multiple models (LSTM, Prophet, Random Forest)
  4. Evaluate & compare models
  5. Log to MLflow
  6. Register best model to production
- **Output**: Registered model in MLflow Model Registry

### 5. Real-time Prediction Pipeline
- **Type**: Scheduled batch inference
- **Frequency**: Every 5 minutes
- **Steps**:
  1. Load production model from MLflow
  2. Read latest Gold features (last 100 records)
  3. Create sequences for LSTM
  4. Make predictions
  5. Write predictions to Gold layer
  6. Generate trading signals
- **Output**: Predictions table with confidence scores

## 🔧 Key Technologies & Rationale

### Azure Event Hubs vs Kafka
- **Why Event Hubs**: Fully managed, integrated with Azure ecosystem, Kafka-compatible
- **Alternative**: Self-managed Kafka on VMs (more complex, higher operational overhead)

### Delta Lake vs Parquet
- **Why Delta Lake**: ACID transactions, time travel, schema evolution, upserts/deletes
- **Benefit**: Can replay data, handle late-arriving data, update historical records

### Databricks vs Azure Synapse
- **Why Databricks**: Superior ML/AI capabilities, MLflow integration, better notebooks
- **When to use Synapse**: Heavy SQL analytics, data warehousing workloads

### LSTM vs Transformer Models
- **Why LSTM**: Good for sequence prediction, lower computational cost, proven for stock data
- **Future**: Can upgrade to Transformers (BERT-style) for better accuracy

## 💰 Cost Optimization Strategies

### 1. Event Hubs
- Use **Basic tier** for development ($11/month)
- Upgrade to **Standard tier** for production ($23/month + throughput units)
- Enable **Auto-Inflate** for traffic spikes

### 2. Storage (ADLS Gen2)
- Use **Hot tier** for current month data
- Move to **Cool tier** after 30 days (50% cost reduction)
- Use **Archive tier** for compliance (95% cost reduction)
- Enable **lifecycle management policies**

### 3. Databricks
- Use **job clusters** instead of all-purpose clusters (60% cheaper)
- Enable **auto-termination** (30 minutes idle)
- Use **Spot VMs** for non-critical workloads (60-80% discount)
- Right-size clusters (don't over-provision)

### 4. Data Optimization
- **Optimize tables regularly**: `OPTIMIZE table ZORDER BY (symbol)`
- **Vacuum old files**: `VACUUM table RETAIN 168 HOURS`
- **Partition pruning**: Query specific dates/symbols only
- **Caching**: Cache frequently accessed data

## 🛡️ Security Best Practices

### 1. Network Security
- Enable **Private Endpoints** for ADLS and Event Hubs
- Use **Azure Private Link** for Databricks
- Configure **NSGs** (Network Security Groups)
- Enable **Firewall rules** on storage accounts

### 2. Identity & Access
- Use **Managed Identities** for service-to-service auth
- Implement **RBAC** (Role-Based Access Control)
- Store secrets in **Azure Key Vault**
- Enable **Azure AD** authentication for Databricks

### 3. Data Protection
- Enable **encryption at rest** (default for ADLS)
- Use **TLS 1.2+** for data in transit
- Implement **column-level encryption** for sensitive data
- Enable **audit logging** for compliance

### 4. Monitoring & Alerts
- Set up **Azure Monitor** alerts for anomalies
- Enable **diagnostic logs** for all services
- Configure **cost alerts** to prevent overspending
- Use **Application Insights** for custom telemetry

## 📈 Performance Tuning

### Databricks Cluster Configuration
```
Production Cluster:
├─ Runtime: 13.3 LTS ML
├─ Driver: Standard_DS3_v2 (4 cores, 14GB RAM)
├─ Workers: 2-8 x Standard_DS3_v2 (autoscale)
├─ Autoscaling: Enabled
├─ Auto-termination: 30 minutes
└─ Optimizations:
   ├─ Delta cache enabled
   ├─ Adaptive query execution
   └─ Auto optimize writes
```

### Query Optimization
```sql
-- Bad: Full table scan
SELECT * FROM gold_ml_features WHERE symbol = 'AAPL';

-- Good: Partition pruning
SELECT * 
FROM gold_ml_features 
WHERE quote_date >= '2024-01-01' 
  AND symbol = 'AAPL';

-- Better: Z-ORDER optimization
OPTIMIZE gold_ml_features ZORDER BY (symbol, quote_datetime);
```

### Streaming Optimization
```python
# Configure for throughput
.option("maxEventsPerTrigger", 1000)      # Process 1000 events per batch
.option("maxOffsetsPerTrigger", 10000)     # Limit offset range
.trigger(processingTime='5 seconds')       # Micro-batch every 5 seconds
```

## 🔄 Disaster Recovery & High Availability

### Backup Strategy
1. **Delta Lake Time Travel**: Keep 7 days of history
2. **Azure Backup**: Daily snapshots of critical tables
3. **Geo-Redundancy**: Enable GRS for storage accounts
4. **MLflow Model Registry**: Version all models

### High Availability
1. **Event Hubs**: Multi-zone deployment
2. **ADLS Gen2**: ZRS (Zone-Redundant Storage)
3. **Databricks**: Multi-cluster load balancing
4. **Failover Plan**: Documented runbook for outages

## 📚 Additional Resources

- [Azure Architecture Center](https://docs.microsoft.com/en-us/azure/architecture/)
- [Databricks Best Practices](https://docs.databricks.com/best-practices/index.html)
- [Delta Lake Guide](https://docs.delta.io/latest/index.html)
- [MLflow Documentation](https://mlflow.org/docs/latest/index.html)
- [Event Hubs Kafka](https://docs.microsoft.com/en-us/azure/event-hubs/event-hubs-for-kafka-ecosystem-overview)

## 🎯 Success Metrics

### Pipeline Health
- ✅ Bronze ingestion lag < 5 seconds
- ✅ Silver transformation completes in < 2 minutes
- ✅ Gold features generated in < 5 minutes
- ✅ ML predictions updated every 5 minutes
- ✅ End-to-end latency < 10 minutes

### Model Performance
- ✅ LSTM RMSE < $2.00 for AAPL
- ✅ Prophet MAPE < 3%
- ✅ Random Forest accuracy > 60% for direction
- ✅ Trading signal accuracy > 55%

### Operational
- ✅ 99.9% uptime
- ✅ Daily cost < $5
- ✅ Zero data loss
- ✅ All secrets in Key Vault
