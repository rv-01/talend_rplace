# Enterprise ETL Framework: Airflow + PySpark Solution Design

## 1. Solution Architecture

### 1.1 High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                          OpenShift Cluster                      │
├─────────────────────────────────────────────────────────────────┤
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐  │
│  │   Data Landing  │  │     Airflow     │  │   Spark Cluster │  │
│  │   (PVC/NFS)     │  │   - WebServer   │  │  - Driver/Exec  │  │
│  │                 │  │   - Scheduler   │  │  - Operator     │  │
│  │ /landing/       │  │   - Workers     │  │                 │  │
│  │ /archive/       │  │   - Postgres    │  │                 │  │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘  │
├─────────────────────────────────────────────────────────────────┤
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐  │
│  │   Config Repo   │  │   Vault/Secrets │  │   Monitoring    │  │
│  │   (Git/GitOps)  │  │   - DB Creds    │  │   - Prometheus  │  │
│  │                 │  │   - Oracle Wall │  │   - Grafana     │  │
│  │ YAML Configs    │  │                 │  │   - Alerts      │  │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
         │                        │                        │
         ▼                        ▼                        ▼
┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
│   Oracle DB     │  │    MySQL DB     │  │   Control DB    │
│   - RAW Tables  │  │   - RAW Tables  │  │   - run_ledger  │
│   - CUR Tables  │  │   - CUR Tables  │  │   - dq_results  │
│   - GOLD Tables │  │   - GOLD Tables │  │   - lineage     │
└─────────────────┘  └─────────────────┘  └─────────────────┘
```

### 1.2 Data Flow Architecture

```
CSV Files → File Detection → Schema Validation → RAW Load → DQ Checks → Transformation → CUR Load → Aggregation → GOLD Load
     ↓             ↓              ↓              ↓           ↓              ↓             ↓             ↓
Landing Zone → Airflow Sensor → Spark Job → Raw Tables → Python → Spark Job → Cur Tables → Spark Job → Gold Tables
```

## 2. Component Design

### 2.1 Core Framework Components

#### 2.1.1 Configuration Management
- **YAML Schema**: Dataset definitions with validation
- **Config Loader**: Runtime configuration parsing
- **DAG Factory**: Dynamic DAG generation
- **Environment Management**: Dev/Test/Prod configurations

#### 2.1.2 Data Processing Engine
- **File Processor**: CSV detection and validation
- **Raw Loader**: Standardized ingestion to RAW tables
- **Transformer**: Business logic and data cleansing
- **Quality Engine**: Configurable DQ rules and validation
- **Lineage Tracker**: Automated metadata capture

#### 2.1.3 Control Framework
- **Run Manager**: Batch tracking and orchestration
- **Audit Logger**: Comprehensive audit trail
- **Error Handler**: Failure management and recovery
- **Notification Engine**: Alerting and reporting

## 3. Database Schema Design

### 3.1 Control Database Schema

```sql
-- Control database: etl_ctrl
-- Run tracking and orchestration
CREATE TABLE run_ledger (
    run_id VARCHAR(50) PRIMARY KEY,
    dag_id VARCHAR(100) NOT NULL,
    dataset_name VARCHAR(100) NOT NULL,
    batch_id VARCHAR(50) NOT NULL,
    run_date DATE NOT NULL,
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP,
    status VARCHAR(20) NOT NULL, -- RUNNING, SUCCESS, FAILED, RETRY
    source_file_path VARCHAR(500),
    source_file_size BIGINT,
    raw_row_count BIGINT,
    cur_row_count BIGINT,
    gold_row_count BIGINT,
    error_message TEXT,
    created_by VARCHAR(50) DEFAULT 'etl_framework',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dataset registry and metadata
CREATE TABLE dataset_registry (
    dataset_id VARCHAR(100) PRIMARY KEY,
    domain VARCHAR(50) NOT NULL,
    dataset_name VARCHAR(100) NOT NULL,
    description TEXT,
    owner_email VARCHAR(100),
    config_path VARCHAR(500),
    target_database VARCHAR(50),
    raw_table_name VARCHAR(100),
    cur_table_name VARCHAR(100),
    gold_table_name VARCHAR(100),
    business_keys TEXT, -- JSON array
    scd_type VARCHAR(10),
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Data quality rules definition
CREATE TABLE dq_rules (
    rule_id VARCHAR(100) PRIMARY KEY,
    dataset_id VARCHAR(100) NOT NULL,
    rule_name VARCHAR(100) NOT NULL,
    rule_type VARCHAR(50) NOT NULL, -- ROW_COUNT, NON_NULL, RANGE, CUSTOM
    rule_config TEXT, -- JSON configuration
    severity VARCHAR(20) NOT NULL, -- CRITICAL, WARNING, INFO
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (dataset_id) REFERENCES dataset_registry(dataset_id)
);

-- Data quality results tracking
CREATE TABLE dq_results (
    result_id VARCHAR(100) PRIMARY KEY,
    run_id VARCHAR(50) NOT NULL,
    rule_id VARCHAR(100) NOT NULL,
    dataset_id VARCHAR(100) NOT NULL,
    rule_name VARCHAR(100) NOT NULL,
    expected_value VARCHAR(100),
    actual_value VARCHAR(100),
    status VARCHAR(20) NOT NULL, -- PASSED, FAILED, WARNING
    error_details TEXT,
    execution_time_ms BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (run_id) REFERENCES run_ledger(run_id),
    FOREIGN KEY (rule_id) REFERENCES dq_rules(rule_id)
);

-- Data lineage tracking
CREATE TABLE lineage_edges (
    lineage_id VARCHAR(100) PRIMARY KEY,
    run_id VARCHAR(50) NOT NULL,
    source_type VARCHAR(50) NOT NULL, -- FILE, TABLE
    source_name VARCHAR(200) NOT NULL,
    target_type VARCHAR(50) NOT NULL, -- TABLE
    target_name VARCHAR(200) NOT NULL,
    transformation_type VARCHAR(50), -- LOAD, TRANSFORM, AGGREGATE
    row_count BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (run_id) REFERENCES run_ledger(run_id)
);

-- Process monitoring and alerts
CREATE TABLE process_alerts (
    alert_id VARCHAR(100) PRIMARY KEY,
    run_id VARCHAR(50),
    alert_type VARCHAR(50) NOT NULL, -- DQ_FAILURE, RUNTIME_ERROR, SLA_BREACH
    severity VARCHAR(20) NOT NULL,
    message TEXT NOT NULL,
    recipient_list TEXT, -- JSON array of emails
    sent_at TIMESTAMP,
    acknowledged_at TIMESTAMP,
    acknowledged_by VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### 3.2 Data Table Patterns

```sql
-- RAW table pattern (append-only with metadata)
CREATE TABLE raw_<domain>_<dataset> (
    etl_batch_id VARCHAR(50) NOT NULL,
    etl_load_ts TIMESTAMP NOT NULL,
    etl_source_file VARCHAR(500),
    etl_row_number BIGINT,
    -- Business columns from CSV
    column1 VARCHAR(500),
    column2 VARCHAR(500),
    -- ... all columns as VARCHAR initially
    INDEX idx_batch_id (etl_batch_id),
    INDEX idx_load_ts (etl_load_ts)
);

-- CUR table pattern (typed, deduped, SCD)
CREATE TABLE cur_<domain>_<dataset> (
    surrogate_key BIGINT AUTO_INCREMENT PRIMARY KEY,
    business_key VARCHAR(200) NOT NULL,
    -- Business columns with proper types
    column1 INT,
    column2 DECIMAL(10,2),
    column3 DATE,
    -- SCD metadata
    effective_date DATE NOT NULL,
    expiry_date DATE,
    is_current BOOLEAN DEFAULT TRUE,
    created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    modified_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    etl_batch_id VARCHAR(50) NOT NULL,
    UNIQUE KEY uk_business_current (business_key, is_current),
    INDEX idx_business_key (business_key),
    INDEX idx_effective_date (effective_date)
);

-- GOLD table pattern (aggregated, dimensional)
CREATE TABLE gold_<domain>_<dataset_summary> (
    summary_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    summary_date DATE NOT NULL,
    dimension1 VARCHAR(100),
    dimension2 VARCHAR(100),
    measure1 DECIMAL(15,2),
    measure2 BIGINT,
    etl_batch_id VARCHAR(50) NOT NULL,
    created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_summary (summary_date, dimension1, dimension2)
);
```

## 4. Configuration Schema

### 4.1 Dataset Configuration YAML Schema

```yaml
# File: pipelines/sales/customer_orders.yaml
dataset:
  # Basic metadata
  id: "sales_customer_orders"
  domain: "sales"
  name: "customer_orders"
  description: "Daily customer order transactions"
  owner_email: "data-team@company.com"
  
  # Source configuration
  source:
    type: "csv"
    landing_path: "/data/landing/sales/customer_orders"
    file_pattern: "customer_orders_*.csv"
    delimiter: ","
    header: true
    encoding: "utf-8"
    archive_path: "/data/archive/sales/customer_orders"
    
  # Target database configuration
  target:
    database: "mysql"  # or "oracle"
    connection_id: "mysql_prod"
    schema: "sales_db"
    
  # Table definitions
  tables:
    raw:
      name: "raw_sales_customer_orders"
      create_if_not_exists: true
    cur:
      name: "cur_sales_customer_orders"
      create_if_not_exists: true
    gold:
      name: "gold_sales_order_summary"
      create_if_not_exists: true
      
  # Schema definition
  schema:
    - name: "order_id"
      type: "string"
      nullable: false
      description: "Unique order identifier"
    - name: "customer_id"
      type: "integer"
      nullable: false
      description: "Customer identifier"
    - name: "order_date"
      type: "date"
      nullable: false
      format: "yyyy-MM-dd"
    - name: "order_amount"
      type: "decimal"
      precision: 10
      scale: 2
      nullable: false
    - name: "product_category"
      type: "string"
      nullable: true
      
  # Business logic configuration
  business_logic:
    primary_keys: ["order_id"]
    business_keys: ["order_id", "customer_id"]
    scd_type: "SCD1"  # or "SCD2"
    deduplication_strategy: "last_occurrence"
    
  # Transformation rules
  transformations:
    - name: "standardize_product_category"
      type: "lookup"
      column: "product_category"
      mapping:
        "Electronics": "ELECTRONICS"
        "Clothing": "APPAREL"
        "Books": "BOOKS"
    - name: "calculate_order_year"
      type: "derived"
      expression: "YEAR(order_date)"
      target_column: "order_year"
      
  # Data quality rules
  data_quality:
    - name: "row_count_check"
      type: "row_count"
      severity: "critical"
      config:
        min_rows: 100
        max_variance_percent: 20
    - name: "order_amount_range"
      type: "range"
      column: "order_amount"
      severity: "warning"
      config:
        min_value: 0.01
        max_value: 10000.00
    - name: "order_id_uniqueness"
      type: "uniqueness"
      column: "order_id"
      severity: "critical"
    - name: "required_fields"
      type: "non_null"
      columns: ["order_id", "customer_id", "order_date"]
      severity: "critical"
      
  # Aggregation rules for GOLD layer
  aggregations:
    - name: "daily_order_summary"
      group_by: ["order_date", "product_category"]
      measures:
        - name: "total_orders"
          expression: "COUNT(*)"
        - name: "total_amount"
          expression: "SUM(order_amount)"
        - name: "avg_order_value"
          expression: "AVG(order_amount)"
          
  # DAG configuration
  schedule:
    cron: "0 6 * * *"  # Daily at 6 AM
    catchup: false
    max_active_runs: 1
    retries: 2
    retry_delay_minutes: 5
    
  # Notification settings
  notifications:
    on_success: false
    on_failure: true
    on_dq_failure: true
    recipients: ["data-team@company.com", "sales-team@company.com"]
    
  # SLA and monitoring
  sla:
    expected_duration_minutes: 30
    alert_after_minutes: 45
    
  # Environment-specific overrides
  environments:
    dev:
      target:
        connection_id: "mysql_dev"
      schedule:
        cron: "0 */6 * * *"  # Every 6 hours in dev
    test:
      target:
        connection_id: "mysql_test"
      notifications:
        recipients: ["dev-team@company.com"]
```

## 5. Implementation Approach

### 5.1 Development Phases

**Phase 1: Foundation (Weeks 1-3)**
- Set up OpenShift environment
- Deploy Airflow with KubernetesExecutor
- Deploy Spark Operator
- Create control database schema
- Implement configuration framework

**Phase 2: Core Framework (Weeks 4-6)**
- Build DAG factory
- Implement file detection and validation
- Create raw data loader
- Develop basic transformation engine
- Implement audit and lineage tracking

**Phase 3: Data Quality & Advanced Features (Weeks 7-8)**
- Build configurable DQ framework
- Implement SCD support
- Create aggregation engine
- Add error handling and recovery
- Implement notification system

**Phase 4: Testing & Deployment (Weeks 9-10)**
- End-to-end testing
- Performance optimization
- Documentation
- Production deployment
- User training

### 5.2 Key Success Factors

1. **Configuration-Driven**: Zero-code pipeline creation
2. **Robust Error Handling**: Graceful failure recovery
3. **Comprehensive Monitoring**: Full observability
4. **Scalable Architecture**: Handle growth in data volume
5. **Security First**: Proper credential management
6. **Maintainable Code**: Clean, documented, testable

## 6. Technology Stack

### 6.1 Core Technologies
- **Orchestration**: Apache Airflow 2.7+
- **Processing**: Apache Spark 3.4+ with PySpark
- **Container Platform**: OpenShift/Kubernetes
- **Databases**: Oracle 19c+, MySQL 8.0+
- **Configuration**: YAML + JSON Schema validation
- **Source Control**: Git with GitOps workflow

### 6.2 Supporting Technologies
- **Secrets Management**: HashiCorp Vault / OpenShift Secrets
- **Monitoring**: Prometheus + Grafana
- **Logging**: ELK Stack (Elasticsearch, Logstash, Kibana)
- **CI/CD**: Jenkins / Tekton Pipelines
- **Testing**: pytest, Great Expectations (future)

This framework provides a complete replacement for Talend with enterprise-grade capabilities including data quality, lineage, monitoring, and auditability while being fully configurable and maintainable.