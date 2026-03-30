# 🎓 Phase 9 — MLflow & ML Engineering Trên Databricks

> **Mục tiêu Phase này**: Học cách dùng **MLflow** trên Databricks để track experiments, đăng ký models, triển khai model serving, và xây dựng ML pipeline production-ready.

---

## 1. MLflow Là Gì?

### 🤔 Vấn Đề Của ML Không Có MLflow

| Vấn đề | Mô tả |
|:--|:--|
| **"Model nào tốt nhất?"** | Train 50 models, quên mất params của model #37 |
| **"Code nào chạy model này?"** | Notebook thay đổi liên tục, không biết version nào |
| **"Deploy model gì?"** | Gửi file pickle trên Slack cho team backend 😱 |
| **"Model production bị sai!"** | Không rollback được, không biết model cũ ở đâu |

### ✨ MLflow = "Version Control Cho ML"

```
┌─────────────────────────────────────────────────────────┐
│                       MLflow                             │
├─────────────────────────────────────────────────────────┤
│                                                          │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  │
│  │   Tracking   │  │   Registry   │  │   Serving    │  │
│  │              │  │              │  │              │  │
│  │ Experiments  │  │ Model Store  │  │ Deploy &     │  │
│  │ Params       │  │ Versioning   │  │ Predict      │  │
│  │ Metrics      │  │ Staging/Prod │  │ REST API     │  │
│  │ Artifacts    │  │ Approval     │  │ Batch/Stream │  │
│  └──────────────┘  └──────────────┘  └──────────────┘  │
│                                                          │
└─────────────────────────────────────────────────────────┘
```

| Component | Chức năng | Ví dụ đời thực |
|:--|:--|:--|
| **Tracking** | Ghi lại mọi thí nghiệm (params, metrics, artifacts) | Lab notebook ghi kết quả thí nghiệm |
| **Model Registry** | Kho lưu trữ models có version | Kho hàng sản phẩm có mã số |
| **Model Serving** | Deploy model thành API | Đưa sản phẩm lên kệ bán |

---

## 2. MLflow Tracking — Ghi Nhận Thí Nghiệm

### 🔧 Lab 9.1: Experiment Tracking Cơ Bản

```python
# Cell 1: Import libraries
import mlflow
import mlflow.sklearn
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestRegressor, GradientBoostingRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
import numpy as np
```

```python
# Cell 2: Chuẩn bị data từ Gold layer
df = spark.table("default.gold_customer_360").toPandas()

# Features
features = ["total_orders", "avg_order_value", "customer_lifespan_days"]
target = "total_spent"

# Loại bỏ NULL
df_clean = df[features + [target]].dropna()

X = df_clean[features]
y = df_clean[target]

# Train/Test Split
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

print(f"📊 Train: {len(X_train)} rows, Test: {len(X_test)} rows")
```

```python
# Cell 3: Set Experiment
mlflow.set_experiment("/Users/your-email/experiments/customer-spending-prediction")
```

### 🔧 Lab 9.2: Training Với MLflow Tracking

```python
# Cell 4: Train Model 1 — Linear Regression
with mlflow.start_run(run_name="linear_regression_v1"):
    # Log parameters
    mlflow.log_param("model_type", "LinearRegression")
    mlflow.log_param("features", features)
    mlflow.log_param("test_size", 0.2)
    
    # Train
    model = LinearRegression()
    model.fit(X_train, y_train)
    
    # Predict & Evaluate
    predictions = model.predict(X_test)
    mae = mean_absolute_error(y_test, predictions)
    rmse = np.sqrt(mean_squared_error(y_test, predictions))
    r2 = r2_score(y_test, predictions)
    
    # Log metrics
    mlflow.log_metric("mae", mae)
    mlflow.log_metric("rmse", rmse)
    mlflow.log_metric("r2_score", r2)
    
    # Log model
    mlflow.sklearn.log_model(model, "model")
    
    print(f"📊 Linear Regression: MAE={mae:.2f}, RMSE={rmse:.2f}, R²={r2:.4f}")
```

```python
# Cell 5: Train Model 2 — Random Forest
with mlflow.start_run(run_name="random_forest_v1"):
    # Hyperparameters
    n_estimators = 100
    max_depth = 10
    min_samples_split = 5
    
    # Log ALL parameters
    mlflow.log_param("model_type", "RandomForest")
    mlflow.log_param("n_estimators", n_estimators)
    mlflow.log_param("max_depth", max_depth)
    mlflow.log_param("min_samples_split", min_samples_split)
    mlflow.log_param("features", features)
    
    # Train
    model = RandomForestRegressor(
        n_estimators=n_estimators,
        max_depth=max_depth,
        min_samples_split=min_samples_split,
        random_state=42
    )
    model.fit(X_train, y_train)
    
    # Evaluate
    predictions = model.predict(X_test)
    mae = mean_absolute_error(y_test, predictions)
    rmse = np.sqrt(mean_squared_error(y_test, predictions))
    r2 = r2_score(y_test, predictions)
    
    mlflow.log_metric("mae", mae)
    mlflow.log_metric("rmse", rmse)
    mlflow.log_metric("r2_score", r2)
    
    # Log feature importance
    importance = dict(zip(features, model.feature_importances_))
    for feat, imp in importance.items():
        mlflow.log_metric(f"importance_{feat}", imp)
    
    # Log model
    mlflow.sklearn.log_model(model, "model")
    
    print(f"📊 Random Forest: MAE={mae:.2f}, RMSE={rmse:.2f}, R²={r2:.4f}")
```

```python
# Cell 6: Train Model 3 — Gradient Boosting
with mlflow.start_run(run_name="gradient_boosting_v1"):
    n_estimators = 200
    learning_rate = 0.1
    max_depth = 5
    
    mlflow.log_param("model_type", "GradientBoosting")
    mlflow.log_param("n_estimators", n_estimators)
    mlflow.log_param("learning_rate", learning_rate)
    mlflow.log_param("max_depth", max_depth)
    
    model = GradientBoostingRegressor(
        n_estimators=n_estimators,
        learning_rate=learning_rate,
        max_depth=max_depth,
        random_state=42
    )
    model.fit(X_train, y_train)
    
    predictions = model.predict(X_test)
    mae = mean_absolute_error(y_test, predictions)
    rmse = np.sqrt(mean_squared_error(y_test, predictions))
    r2 = r2_score(y_test, predictions)
    
    mlflow.log_metric("mae", mae)
    mlflow.log_metric("rmse", rmse)
    mlflow.log_metric("r2_score", r2)
    mlflow.sklearn.log_model(model, "model")
    
    print(f"📊 Gradient Boosting: MAE={mae:.2f}, RMSE={rmse:.2f}, R²={r2:.4f}")
```

---

## 3. Xem Experiment Results

### 🔧 Lab 9.3: So Sánh Models

**Cách 1: UI**

Menu trái → **Experiments** → Chọn experiment → Thấy bảng so sánh:

```
┌────────────────────────────────────────────────────────────────┐
│ Experiment: customer-spending-prediction                        │
├──────────────────┬──────────┬──────────┬──────────┬────────────┤
│ Run Name         │ MAE      │ RMSE     │ R² Score │ Duration   │
├──────────────────┼──────────┼──────────┼──────────┼────────────┤
│ linear_reg_v1    │ 125.30   │ 180.50   │ 0.7520   │ 2.1s       │
│ random_forest_v1 │ 85.20    │ 120.10   │ 0.8890   │ 5.3s       │
│ gradient_boost_v1│ 78.50    │ 110.30   │ 0.9060   │ 8.7s       │ ← Best!
└──────────────────┴──────────┴──────────┴──────────┴────────────┘
```

**Cách 2: Code**

```python
# Cell 7: Tìm run tốt nhất bằng code
experiment = mlflow.get_experiment_by_name(
    "/Users/your-email/experiments/customer-spending-prediction"
)

best_run = mlflow.search_runs(
    experiment_ids=[experiment.experiment_id],
    order_by=["metrics.r2_score DESC"],
    max_results=1
).iloc[0]

print(f"🏆 Best Model: {best_run['tags.mlflow.runName']}")
print(f"   R² Score: {best_run['metrics.r2_score']:.4f}")
print(f"   MAE: {best_run['metrics.mae']:.2f}")
print(f"   Run ID: {best_run['run_id']}")
```

---

## 4. Model Registry — Quản Lý Models

### 📖 Model Registry Là Gì?

Model Registry = **"Kho hàng"** lưu trữ models:
- Mỗi model có **versions** (v1, v2, v3...)
- Mỗi version có **stage** (None → Staging → Production → Archived)
- Có **approval workflow** trước khi deploy production

### 🔧 Lab 9.4: Đăng Ký Model

```python
# Cell 8: Đăng ký best model vào Registry
model_name = "customer_spending_predictor"
best_run_id = best_run["run_id"]

# Đăng ký
model_uri = f"runs:/{best_run_id}/model"
registered_model = mlflow.register_model(model_uri, model_name)

print(f"✅ Registered: {model_name} Version {registered_model.version}")
```

### 🔧 Lab 9.5: Quản Lý Model Stages (Unity Catalog)

```python
# Cell 9: Với Unity Catalog, dùng Aliases thay vì Stages
from mlflow import MlflowClient

client = MlflowClient()

# Set alias "champion" cho production model
client.set_registered_model_alias(
    name=model_name,
    alias="champion",          # ← Production model
    version=registered_model.version
)

print(f"✅ Model {model_name} v{registered_model.version} → alias 'champion'")
```

```python
# Cell 10: Load model theo alias
# Dùng model trong production
model_uri = f"models:/{model_name}@champion"
loaded_model = mlflow.sklearn.load_model(model_uri)

# Predict
sample_data = [[5, 150.0, 365]]  # 5 orders, avg 150, 365 days
prediction = loaded_model.predict(sample_data)
print(f"🔮 Predicted spending: {prediction[0]:.2f}")
```

### 📌 Model Lifecycle

```
Train → Log → Register →  Alias: "challenger" → Test → Alias: "champion" → Serve
                                    ↓                         ↓
                              (A/B Testing)           (Production)
                                    ↓
                           Old champion → "archived"
```

---

## 5. AutoML — Training Tự Động

### 📖 AutoML Là Gì?

**AutoML** = Databricks tự thử **nhiều algorithms + hyperparameters** → chọn model tốt nhất cho bạn.

### 🔧 Lab 9.6: AutoML

```python
# Cell 11: AutoML — 1 dòng code!
from databricks import automl

# Chuẩn bị data là Spark DataFrame
df_train = spark.table("default.gold_customer_360").select(
    "total_orders", "avg_order_value", "customer_lifespan_days", "total_spent"
).dropna()

# Chạy AutoML
summary = automl.regress(
    dataset=df_train,
    target_col="total_spent",
    primary_metric="rmse",
    timeout_minutes=10,        # Tối đa 10 phút
    max_trials=20              # Tối đa 20 thí nghiệm
)

print(f"🏆 Best trial: {summary.best_trial.model_description}")
print(f"   RMSE: {summary.best_trial.metrics['test_rmse']:.2f}")
print(f"   R²: {summary.best_trial.metrics['test_r2_score']:.4f}")
```

### 📌 AutoML Làm Gì Tự Động?

| Bước | AutoML tự làm |
|:--|:--|
| **Data preprocessing** | Handle missing, encoding, scaling |
| **Feature engineering** | Tạo interaction features |
| **Model selection** | Thử: Random Forest, XGBoost, LightGBM, Linear... |
| **Hyperparameter tuning** | Grid search, Bayesian optimization |
| **Evaluation** | Cross-validation, metrics comparison |
| **Notebook generation** | Tạo notebook cho best model → bạn xem & chỉnh |
| **MLflow logging** | Log tất cả runs tự động |

---

## 6. Batch Inference — Predict Trên Data Lớn

### 🔧 Lab 9.7: Batch Prediction Với Spark

```python
# Cell 12: Load model và predict trên toàn bộ data
import mlflow.pyfunc

# Load model
model = mlflow.pyfunc.load_model(f"models:/{model_name}@champion")

# Chuẩn bị data (Spark → Pandas → Predict → Spark)
df_customers = spark.table("default.gold_customer_360")

# Cách 1: Pandas UDF (distributed)
from pyspark.sql.functions import pandas_udf
import pandas as pd

features_list = ["total_orders", "avg_order_value", "customer_lifespan_days"]

@pandas_udf("double")
def predict_udf(*cols):
    X = pd.concat(cols, axis=1)
    X.columns = features_list
    return pd.Series(model.predict(X))

# Apply predictions
df_with_predictions = df_customers.withColumn(
    "predicted_spending",
    predict_udf(*[df_customers[f] for f in features_list])
)

# Lưu kết quả
(df_with_predictions.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("default.gold_customer_predictions")
)

display(df_with_predictions.select(
    "customer_id", "customer_name", "total_spent", "predicted_spending"
))
```

```python
# Cell 13: Cách 2 — Dùng mlflow.pyfunc.spark_udf (đơn giản hơn)
predict_fn = mlflow.pyfunc.spark_udf(spark, f"models:/{model_name}@champion")

df_predicted = df_customers.withColumn(
    "predicted_spending",
    predict_fn(*features_list)
)

display(df_predicted.select("customer_id", "total_spent", "predicted_spending").limit(10))
```

---

## 7. Model Serving — Deploy REST API

### 🔧 Lab 9.8: Enable Model Serving

**Qua UI**:
1. Vào **Serving** (menu trái)
2. **Create serving endpoint**
3. Chọn model: `customer_spending_predictor` → Version hoặc Alias `champion`
4. Chọn compute size: **Small** (cho demo)
5. Nhấn **Create**

**Qua Code**:
```python
# Cell 14: Tạo serving endpoint bằng API
import requests
import json

# Databricks API
token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
host = spark.conf.get("spark.databricks.workspaceUrl")

endpoint_config = {
    "name": "customer-spending-predictor",
    "config": {
        "served_models": [{
            "model_name": model_name,
            "model_version": str(registered_model.version),
            "workload_size": "Small",
            "scale_to_zero_enabled": True     # Tiết kiệm chi phí khi không dùng
        }]
    }
}

response = requests.post(
    f"https://{host}/api/2.0/serving-endpoints",
    headers={"Authorization": f"Bearer {token}"},
    json=endpoint_config
)

print(f"✅ Endpoint created: {response.json().get('name')}")
```

### 🔧 Lab 9.9: Gọi API Prediction

```python
# Cell 15: Gọi serving endpoint
import requests
import json

token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
host = spark.conf.get("spark.databricks.workspaceUrl")

url = f"https://{host}/serving-endpoints/customer-spending-predictor/invocations"

# Input data
payload = {
    "dataframe_records": [
        {"total_orders": 10, "avg_order_value": 200.0, "customer_lifespan_days": 730},
        {"total_orders": 2, "avg_order_value": 50.0, "customer_lifespan_days": 30},
        {"total_orders": 50, "avg_order_value": 500.0, "customer_lifespan_days": 1825}
    ]
}

response = requests.post(
    url,
    headers={
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    },
    json=payload
)

predictions = response.json()
print("🔮 Predictions:")
for i, pred in enumerate(predictions["predictions"]):
    print(f"   Customer {i+1}: Predicted spending = {pred:.2f}")
```

---

## 8. Feature Store — Quản Lý Features

### 📖 Feature Store Là Gì?

**Feature Store** = Kho lưu trữ **features** (đặc trưng) dùng cho ML:
- **Tái sử dụng** features giữa nhiều models
- **Đồng nhất** features giữa training và serving
- **Lineage** — biết feature đến từ đâu

### 🔧 Lab 9.10: Tạo Feature Table

```python
# Cell 16: Tạo Feature Table
from databricks.feature_engineering import FeatureEngineeringClient

fe = FeatureEngineeringClient()

# Tạo features từ Gold data
customer_features = spark.sql("""
    SELECT
        customer_id,
        total_orders,
        total_spent,
        COALESCE(avg_order_value, 0) AS avg_order_value,
        COALESCE(customer_lifespan_days, 0) AS customer_lifespan_days,
        CASE 
            WHEN total_orders >= 10 THEN 'high'
            WHEN total_orders >= 5 THEN 'medium'
            ELSE 'low'
        END AS activity_level,
        current_timestamp() AS updated_at
    FROM default.gold_customer_360
    WHERE customer_id IS NOT NULL
""")

# Tạo Feature Table trong Unity Catalog
fe.create_table(
    name="sales_learning.gold.customer_features",
    primary_keys=["customer_id"],
    df=customer_features,
    description="Customer features for ML models: order history, spending patterns"
)

print("✅ Feature Table created: sales_learning.gold.customer_features")
```

```python
# Cell 17: Training với Feature Store
from databricks.feature_engineering import FeatureLookup

# Define feature lookups
feature_lookups = [
    FeatureLookup(
        table_name="sales_learning.gold.customer_features",
        feature_names=["total_orders", "avg_order_value", "customer_lifespan_days"],
        lookup_key="customer_id"
    )
]

# Create training set 
training_labels = spark.sql("""
    SELECT customer_id, total_spent AS label
    FROM default.gold_customer_360
    WHERE total_spent IS NOT NULL
""")

training_set = fe.create_training_set(
    df=training_labels,
    feature_lookups=feature_lookups,
    label="label"
)

# Convert to Pandas
training_df = training_set.load_df().toPandas()
print(f"📊 Training set: {len(training_df)} rows, {len(training_df.columns)} columns")
```

---

## 9. ML Pipeline Production — Best Practices

### 📌 Production ML Checklist

| # | Category | Best Practice |
|:--|:--|:--|
| **1** | **Experiment** | Mỗi model có dedicated experiment path |
| **2** | **Tracking** | Log TẤT CẢ params, metrics, artifacts |
| **3** | **Registry** | Dùng aliases: `champion` (prod), `challenger` (staging) |
| **4** | **Data** | Dùng Feature Store cho consistency train/serve |
| **5** | **Serving** | Enable `scale_to_zero` để tiết kiệm khi idle |
| **6** | **Monitoring** | Track prediction drift, data drift |
| **7** | **Retraining** | Schedule retraining khi metrics giảm |
| **8** | **Versioning** | Mỗi experiment run → model version → traceable |

### 📌 ML Pipeline Architecture

```
┌────────────────────────────────────────────────────────────────┐
│                    ML PIPELINE ON DATABRICKS                    │
│                                                                │
│  ┌──────────┐     ┌──────────┐     ┌──────────┐              │
│  │ Feature  │────→│ Training │────→│ Registry │              │
│  │ Store    │     │ + MLflow │     │ (Version)│              │
│  └──────────┘     └──────────┘     └─────┬────┘              │
│       ↑                                   │                    │
│       │           ┌──────────────────────┐│                    │
│       │           │  Model Validation    ││                    │
│  ┌────┴─────┐     │  (A/B test,         │▼                    │
│  │ ELT      │     │   champion vs       │┌──────────┐        │
│  │ Pipeline │     │   challenger)       ││ Serving  │        │
│  │ (DLT)    │     └──────────────────────┘│ Endpoint │        │
│  └──────────┘                              └──────────┘        │
│                                                                │
│  ┌──────────────────────────────────────────────────────┐     │
│  │ Monitoring: prediction drift, data drift, latency    │     │
│  └──────────────────────────────────────────────────────┘     │
│                                                                │
└────────────────────────────────────────────────────────────────┘
```

---

## 10. Tổng Kết Phase 9

### ✅ Checklist

| # | Kỹ năng | Trạng thái |
|:--|:--|:--|
| 1 | Hiểu MLflow 3 components (Tracking, Registry, Serving) | ⬜ |
| 2 | Log params, metrics, model trong mlflow.start_run | ⬜ |
| 3 | So sánh experiments qua UI và code | ⬜ |
| 4 | Đăng ký model vào Registry | ⬜ |
| 5 | Quản lý model aliases (champion/challenger) | ⬜ |
| 6 | Dùng AutoML để auto-train | ⬜ |
| 7 | Batch inference với spark_udf | ⬜ |
| 8 | Deploy Model Serving endpoint | ⬜ |
| 9 | Gọi REST API prediction | ⬜ |
| 10 | Tạo và dùng Feature Store | ⬜ |

---

## 🧪 Quiz Phase 9

1. **MLflow Tracking** lưu trữ những gì cho mỗi run?
2. Bạn train 3 models. Làm sao tìm model có R² cao nhất bằng code?
3. **Model Registry** alias `champion` và `challenger` dùng để làm gì?
4. **AutoML** làm gì mà bạn không cần làm?
5. **Feature Store** giải quyết vấn đề gì mà tự tạo features bằng tay không giải quyết được?

### 📝 Đáp Án Gợi Ý

<details>
<summary>👉 Click để xem đáp án</summary>

1. MLflow Tracking lưu: **Parameters** (hyperparameters), **Metrics** (MAE, RMSE, R²), **Artifacts** (model files, plots), **Source** (notebook/code), **Tags** (metadata), **Timestamp** & **Duration**.

2. ```python
best = mlflow.search_runs(
    experiment_ids=[exp.experiment_id],
    order_by=["metrics.r2_score DESC"],
    max_results=1
)
```

3. `champion` = model đang chạy **production**, phục vụ users. `challenger` = model mới, đang **test** (A/B test). Nếu challenger tốt hơn → promote lên `champion`, model cũ → `archived`.

4. AutoML tự động: data preprocessing, feature engineering, thử nhiều algorithms (RF, XGBoost, LightGBM...), hyperparameter tuning, cross-validation, logging MLflow, tạo notebook giải thích.

5. Feature Store đảm bảo: (a) **Consistency** — features giống nhau giữa training và serving (tránh training-serving skew), (b) **Reusability** — nhiều models dùng chung features, (c) **Lineage** — biết feature đến từ table/pipeline nào, (d) **Point-in-time** correctness — tránh data leakage.

</details>

---

## 🎯 Tổng Kết Phase 9

### 🗺️ Tổng Kết Từ Phase 0 → 9

| Phase | Chủ Đề | Key Skill |
|:--|:--|:--|
| **0** | Big Picture | Lakehouse Architecture |
| **1** | Workspace | Cluster, Notebook, Delta basics |
| **2** | Data Ingestion | Auto Loader |
| **3** | Delta Lake | ACID, Time Travel, MERGE |
| **4** | ELT | Bronze → Silver → Gold |
| **5** | Workflows | Jobs, Schedule, Alerts |
| **6** | Unity Catalog | Governance, Lineage |
| **7** | Production | Performance, Monitoring |
| **8** | Delta Live Tables | Declarative pipelines |
| **9** | MLflow | ML lifecycle management |

> *"Data Engineer giỏi không chỉ biết di chuyển dữ liệu. Họ biết xây hệ thống để dữ liệu tự di chuyển đúng nơi, đúng lúc, đúng chất lượng — và khi có gì sai, họ biết ngay lập tức."* 🌟

> ✅ Tiếp theo: **Phase 10 — Structured Streaming** để hoàn thiện năng lực realtime pipeline.
