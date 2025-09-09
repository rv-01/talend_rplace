# ETL Framework - Complete Documentation

## Table of Contents

1. [Introduction](#introduction)
2. [Quick Start Guide](#quick-start-guide)
3. [Configuration Reference](#configuration-reference)
4. [CLI Usage](#cli-usage)
5. [Web UI Guide](#web-ui-guide)
6. [Data Quality Framework](#data-quality-framework)
7. [Performance Optimization](#performance-optimization)
8. [Migration from Talend](#migration-from-talend)
9. [API Reference](#api-reference)
10. [Troubleshooting](#troubleshooting)
11. [Best Practices](#best-practices)
12. [Contributing](#contributing)

---

## Introduction

The ETL Framework is a modern, cloud-native data processing platform that replaces traditional ETL tools like Talend with a configuration-driven approach using Apache Airflow for orchestration and Apache Spark for data processing.

### Key Features

- **Configuration-Driven**: Define pipelines with YAML, no code changes needed
- **Enterprise-Grade**: Built-in data quality, lineage tracking, and audit trails
- **Cloud-Native**: Kubernetes-native with auto-scaling capabilities
- **Observability**: Comprehensive monitoring, alerting, and performance analytics
- **Security**: Enterprise security with encryption, RBAC, and secrets management

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                       ETL Framework Architecture                 │
├─────────────────────────────────────────────────────────────────┤
│  Web UI          CLI Tools        Monitoring & Alerts           │
├─────────────────────────────────────────────────────────────────┤
│  Apache Airflow (Orchestration)    Apache Spark (Processing)    │
├─────────────────────────────────────────────────────────────────┤
│  Control Database     Config Management     Security Layer      │
├─────────────────────────────────────────────────────────────────┤
│  Kubernetes Infrastructure (OpenShift)                          │
└─────────────────────────────────────────────────────────────────┘
```

---

## Quick Start Guide

### Prerequisites

- OpenShift/Kubernetes cluster
- Helm 3.x
- kubectl CLI
- Access to target databases (MySQL/Oracle)

### Installation

1. **Clone the repository**
   ```bash
   git clone https://github.com/company/etl-framework.git
   cd etl-framework
   ```

2. **Deploy the framework**
   ```bash
   ./scripts/deploy.sh dev
   ```

3. **Verify installation**
   ```bash
   kubectl get pods -n etl-framework-dev
   ```

4. **Access the UI**
   ```bash
   kubectl port-forward svc/etl-framework-webserver 8080:8080 -n etl-framework-dev
   ```
   Open http://localhost:8080 (admin/admin)

### Create Your First Pipeline

1. **Generate configuration template**
   ```bash
   ./cli/etl_cli.py config create sales customer_orders
   ```

2. **Edit the configuration**
   ```yaml
   # configs/pipelines/sales/customer_orders.yaml
   dataset:
     id: "sales_customer_orders"
     domain: "sales"
     name: "customer_orders"
     owner_email: "your-email@company.com"
   
   source:
     type: "csv"
     landing_path: "/data/landing/sales/customer_orders"
     file_pattern: "orders_*.csv"
   
   target:
     database: "mysql"
     connection_id: "mysql_dev"
   
   schema:
     - name: "order_id"
       type: "string"
       nullable: false
     - name: "customer_id"
       type: "integer"
       nullable: false
     - name: "order_amount"
       type: "decimal"
       precision: 10
       scale: 2
   ```

3. **Deploy the configuration**
   ```bash
   ./cli/etl_cli.py deploy update --env dev --config-only
   ```

4. **Monitor execution**
   ```bash
   ./cli/etl_cli.py pipeline status --days 1
   ```

---

## Configuration Reference

### Dataset Configuration Schema

```yaml
dataset:
  id: string                    # Unique identifier (required)
  domain: string               # Business domain (required)
  name: string                 # Display name (required)
  description: string          # Pipeline description
  owner_email: string          # Owner email (required)

source:
  type: "csv"                  # Source type (required)
  landing_path: string         # File landing directory (required)
  file_pattern: string         # File name pattern (required)
  delimiter: string            # CSV delimiter (default: ",")
  header: boolean              # Has header row (default: true)
  encoding: string             # File encoding (default: "utf-8")
  archive_path: string         # Archive directory

target:
  database: "mysql" | "oracle" # Target database type (required)
  connection_id: string        # Airflow connection ID (required)
  schema: string              # Database schema

tables:
  raw:
    name: string              # Raw table name
    create_if_not_exists: boolean
  cur:
    name: string              # Curated table name
    create_if_not_exists: boolean
  gold:
    name: string              # Aggregated table name
    create_if_not_exists: boolean

schema:
  - name: string              # Column name (required)
    type: string              # Data type (required)
    nullable: boolean         # Nullable (default: true)
    precision: integer        # For decimal types
    scale: integer           # For decimal types
    format: string           # For date/timestamp types
    description: string      # Column description

business_logic:
  primary_keys: array         # Primary key columns
  business_keys: array       # Business key columns
  scd_type: "SCD1" | "SCD2"  # Slowly changing dimension type
  deduplication_strategy: string

transformations:
  - name: string              # Transformation name
    type: string              # Transformation type
    column: string            # Target column
    mapping: object           # Value mappings
    expression: string        # SQL expression
    target_column: string     # New column name

data_quality:
  - name: string              # Rule name
    type: string              # Rule type
    severity: string          # "critical" | "warning" | "info"
    column: string            # Target column
    columns: array            # Multiple columns
    config: object            # Rule-specific configuration

aggregations:
  - name: string              # Aggregation name
    group_by: array           # Grouping columns
    measures:
      - name: string          # Measure name
        expression: string    # SQL expression

schedule:
  cron: string                # Cron expression
  catchup: boolean            # Backfill on deploy
  max_active_runs: integer    # Concurrent runs limit
  retries: integer            # Retry attempts
  retry_delay_minutes: integer

notifications:
  on_success: boolean
  on_failure: boolean
  on_dq_failure: boolean
  recipients: array           # Email addresses

environments:
  dev: object                 # Environment overrides
  test: object
  prod: object
```

### Data Quality Rules

#### Row Count Check
```yaml
- name: "row_count_validation"
  type: "row_count"
  severity: "critical"
  config:
    min_rows: 100
    max_variance_percent: 20
```

#### Non-Null Validation
```yaml
- name: "required_fields"
  type: "non_null"
  columns: ["customer_id", "order_date"]
  severity: "critical"
```

#### Range Validation
```yaml
- name: "amount_range"
  type: "range"
  column: "order_amount"
  severity: "warning"
  config:
    min_value: 0.01
    max_value: 10000.00
```

#### Uniqueness Check
```yaml
- name: "unique_orders"
  type: "uniqueness"
  column: "order_id"
  severity: "critical"
```

#### Custom SQL Rule
```yaml
- name: "valid_status"
  type: "custom"
  severity: "warning"
  config:
    query: "SELECT COUNT(*) FROM {table} WHERE status NOT IN ('ACTIVE', 'PENDING', 'COMPLETE')"
    expected_value: 0
```

---

## CLI Usage

### Installation
```bash
pip install -r setup/requirements-ui.txt
```

### Configuration Management

```bash
# Validate configuration file
etl_cli config validate sales/customer_orders.yaml

# Create new configuration from template
etl_cli config create sales customer_orders --template advanced

# List all configurations
etl_cli config list

# Deploy configuration updates
etl_cli deploy update --env prod --config-only
```

### Pipeline Monitoring

```bash
# Check pipeline status
etl_cli pipeline status --days 7 --status FAILED

# View pipeline logs
etl_cli pipeline logs sales_customer_orders --limit 5

# Generate data quality report
etl_cli pipeline dq-report sales_customer_orders --days 30
```

### System Health

```bash
# Overall health check
etl_cli monitor health

# Performance analysis
etl_cli monitor performance sales_customer_orders
```

### Environment Management

```bash
# Set default environment
export ETL_ENV=prod

# Override for specific command
etl_cli --env test pipeline status
```

---

## Web UI Guide

### Dashboard

The main dashboard provides:
- **System Health Metrics**: Success rates, failure counts, pipeline activity
- **Performance Charts**: Execution trends, throughput analysis
- **Recent Activity**: Latest pipeline runs with status indicators
- **Alert Summary**: Critical issues requiring attention

### Pipeline Management

**Pipeline List**: View all configured pipelines with:
- Status indicators (Active/Inactive)
- Last run status and timestamp
- Data volume statistics
- Owner information

**Pipeline Details**: Deep dive into specific pipelines:
- Execution history with duration trends
- Data quality results and trends
- Configuration view and edit
- Lineage visualization
- Performance metrics

### Data Quality Dashboard

- **Quality Score Trends**: Track DQ improvements over time
- **Rule Performance**: Success rates by rule type and severity
- **Failure Analysis**: Common failure patterns and root causes
- **Recommendation Engine**: Automated suggestions for improvements

### Lineage Visualization

Interactive data lineage showing:
- Source to target data flow
- Transformation steps and logic
- Impact analysis for changes
- Data dependencies across pipelines

### User Management

- **Role-Based Access**: Admin, Developer, Viewer roles
- **Pipeline Ownership**: Assign and transfer ownership
- **Audit Logs**: Track user actions and changes

---

## Data Quality Framework

### Built-in Rules

The framework includes comprehensive data quality rules:

1. **Structural Rules**
   - Schema compliance
   - Column presence/absence
   - Data type validation

2. **Content Rules**
   - Non-null constraints
   - Value range validation
   - Pattern matching (regex)
   - Enumeration checks

3. **Statistical Rules**
   - Row count validation
   - Uniqueness constraints
   - Distribution analysis
   - Outlier detection

4. **Business Rules**
   - Custom SQL validations
   - Cross-table referential integrity
   - Business logic validation

### Quality Score Calculation

```
Quality Score = (Passed Rules / Total Rules) * 100
Weighted by severity:
- Critical failures: -20 points each
- Warning failures: -5 points each
- Info failures: -1 point each
```

### Automated Data Profiling

The framework automatically profiles datasets to:
- Identify data patterns and anomalies
- Suggest appropriate quality rules
- Monitor data drift over time
- Generate quality improvement recommendations

### Quality Gates

Configure quality gates to:
- Block pipeline execution on critical failures
- Send alerts on quality degradation
- Automatically quarantine bad data
- Trigger remediation workflows

---

## Performance Optimization

### Performance Analysis

Use the performance optimizer to analyze:

```python
from tools.performance_optimizer import PerformanceOptimizer

optimizer = PerformanceOptimizer(db_manager)
analysis = optimizer.analyze_pipeline_performance('sales_customer_orders', days=30)

# Generate optimization report
report = optimizer.generate_optimization_report(['sales_customer_orders'])
print(report)
```

### Optimization Strategies

#### Spark Optimization

1. **Resource Tuning**
   ```yaml
   spark:
     driver_memory: "2g"
     executor_memory: "4g"
     executor_cores: 2
     num_executors: 4
   ```

2. **Partitioning Strategy**
   ```python
   # Configure optimal partitioning
   df.repartition(200, "date_column")
   ```

3. **Caching Strategy**
   ```python
   # Cache frequently accessed data
   df.cache()
   ```

#### Database Optimization

1. **Parallel Loading**
   ```yaml
   database:
     batch_size: 10000
     parallel_writes: 4
     use_bulk_insert: true
   ```

2. **Indexing Strategy**
   ```sql
   -- Create indexes on business keys
   CREATE INDEX idx_customer_date ON cur_sales_customer_orders(customer_id, order_date);
   ```

#### File Processing Optimization

1. **File Size Management**
   ```yaml
   source:
     max_file_size_mb: 500
     compression: "gzip"
   ```

2. **Parallel Processing**
   ```yaml
   processing:
     parallel_files: true
     max_concurrent_files: 3
   ```

### Performance Monitoring

Key metrics to monitor:
- **Throughput**: Records processed per second
- **Latency**: End-to-end pipeline duration
- **Resource Utilization**: CPU, memory, I/O usage
- **Error Rates**: Failure frequency and patterns

---

## Migration from Talend

### Migration Process

1. **Assessment Phase**
   ```bash
   python tools/talend_migrator.py analyze /path/to/talend/jobs
   ```

2. **Automatic Conversion**
   ```bash
   python tools/talend_migrator.py convert /path/to/talend/jobs /output/configs
   ```

3. **Manual Review**
   - Review generated configurations
   - Update connection settings
   - Validate transformation logic
   - Test with sample data

4. **Deployment**
   ```bash
   etl_cli deploy update --env dev --config-only
   ```

### Component Mapping

| Talend Component | ETL Framework Equivalent |
|------------------|-------------------------|
| tFileInputDelimited | Source CSV configuration |
| tMap | Transformation rules |
| tMysqlOutput | Target MySQL configuration |
| tFilterRow | Data quality rules |
| tUniqRow | Deduplication business logic |
| tSchemaComplianceCheck | Schema validation DQ rules |
| tFlowMeter | Row count DQ rules |

### Migration Complexity Assessment

- **Easy (0-30 points)**: Direct component mapping, minimal custom logic
- **Moderate (31-60 points)**: Some custom transformations, multiple data sources
- **Complex (61-100 points)**: Heavy custom code, complex business logic

### Post-Migration Validation

1. **Data Validation**
   ```bash
   # Compare record counts
   etl_cli pipeline dq-report migrated_pipeline --days 1
   ```

2. **Performance Comparison**
   ```bash
   # Analyze performance metrics
   etl_cli monitor performance migrated_pipeline
   ```

3. **Quality Verification**
   ```bash
   # Run comprehensive quality checks
   etl_cli pipeline validate migrated_pipeline
   ```

---

## API Reference

### REST API Endpoints

#### Pipeline Management

```bash
# Get pipeline status
GET /api/pipelines/{dataset_id}/status

# Trigger pipeline execution
POST /api/pipelines/{dataset_id}/trigger

# Get pipeline configuration
GET /api/pipelines/{dataset_id}/config

# Update pipeline configuration
PUT /api/pipelines/{dataset_id}/config
```

#### Data Quality

```bash
# Get DQ results
GET /api/dq/{dataset_id}/results?days=30

# Get DQ rules
GET /api/dq/{dataset_id}/rules

# Create DQ rule
POST /api/dq/{dataset_id}/rules
```

#### Monitoring

```bash
# Get metrics
GET /api/metrics?days=7&dataset_id=sales_orders

# Get health status
GET /api/health

# Get lineage
GET /api/lineage/{dataset_id}
```

### Python SDK

```python
from etl_framework.client import ETLClient

# Initialize client
client = ETLClient(base_url='http://etl-api:8080', api_key='your-api-key')

# Get pipeline status
status = client.pipelines.get_status('sales_customer_orders')

# Trigger pipeline
run_id = client.pipelines.trigger('sales_customer_orders')

# Get DQ results
dq_results = client.data_quality.get_results('sales_customer_orders', days=30)

# Get metrics
metrics = client.monitoring.get_metrics(days=7)
```

---

## Troubleshooting

### Common Issues

#### Pipeline Not Appearing in UI

**Symptoms**: New pipeline configuration not visible in Airflow UI

**Solution**:
```bash
# Check configuration syntax
etl_cli config validate your_config.yaml

# Verify ConfigMap update
kubectl get configmap pipeline-configs -n etl-framework -o yaml

# Restart scheduler
kubectl rollout restart deployment/etl-framework-scheduler -n etl-framework
```

#### Database Connection Failures

**Symptoms**: Tasks failing with connection errors

**Solution**:
```bash
# Test connection in Airflow
kubectl exec deployment/etl-framework-webserver -n etl-framework -- \
  airflow connections test mysql_prod

# Check secrets
kubectl get secret database-secrets -n etl-framework -o yaml

# Verify network connectivity
kubectl exec deployment/etl-framework-webserver -n etl-framework -- \
  nc -zv mysql-host 3306
```

#### High Memory Usage

**Symptoms**: Spark jobs failing with OutOfMemoryError

**Solution**:
```yaml
# Increase executor memory
spark:
  executor_memory: "8g"
  driver_memory: "4g"

# Optimize partitioning
processing:
  partition_size: 1000000
  enable_dynamic_partition: true
```

#### Slow Performance

**Symptoms**: Pipelines taking longer than expected

**Diagnosis**:
```bash
# Analyze performance
etl_cli monitor performance dataset_name

# Check resource usage
kubectl top pods -n etl-framework

# Review Spark UI
kubectl port-forward svc/spark-history-server 18080:18080
```

### Log Analysis

#### Airflow Logs
```bash
# Scheduler logs
kubectl logs deployment/etl-framework-scheduler -n etl-framework -f

# Webserver logs
kubectl logs deployment/etl-framework-webserver -n etl-framework -f

# Task logs (via UI)
# Navigate to Airflow UI > DAGs > Task Instance > Log
```

#### Spark Logs
```bash
# Driver logs
kubectl logs spark-driver-pod -n etl-framework

# Executor logs
kubectl logs spark-executor-pod -n etl-framework

# Application logs
kubectl logs -l spark-role=executor -n etl-framework --tail=100
```

### Debug Mode

Enable debug mode for detailed logging:

```yaml
# In Helm values
airflow:
  logging:
    level: DEBUG
  
spark:
  logging:
    level: DEBUG
```

---

## Best Practices

### Configuration Management

1. **Version Control**
   - Store all configurations in Git
   - Use pull requests for changes
   - Tag releases for deployment tracking

2. **Environment Separation**
   - Maintain separate configs for dev/test/prod
   - Use environment-specific overrides
   - Never hardcode environment-specific values

3. **Documentation**
   - Document business logic in descriptions
   - Maintain ownership information
   - Keep transformation logic comments

### Data Quality

1. **Rule Strategy**
   - Start with critical rules only
   - Gradually add warning and info rules
   - Review and update rules regularly

2. **Performance Impact**
   - Balance quality coverage with performance
   - Use sampling for expensive checks
   - Run comprehensive checks offline

3. **Business Alignment**
   - Involve business stakeholders in rule definition
   - Regular rule effectiveness reviews
   - Clear escalation procedures for failures

### Security

1. **Access Control**
   - Use least privilege principle
   - Regular access reviews
   - Audit all configuration changes

2. **Data Protection**
   - Encrypt sensitive data at rest and in transit
   - Implement data masking for non-production
   - Regular vulnerability assessments

3. **Secrets Management**
   - Never store secrets in configuration files
   - Use proper secret rotation policies
   - Monitor secret access

### Performance

1. **Resource Planning**
   - Monitor resource usage trends
   - Plan for data growth
   - Regular performance reviews

2. **Optimization**
   - Profile pipelines regularly
   - Optimize hot paths first
   - Consider data lifecycle management

3. **Scaling**
   - Design for horizontal scaling
   - Use auto-scaling where appropriate
   - Monitor queue depths and backlogs

### Operational Excellence

1. **Monitoring**
   - Comprehensive alerting strategy
   - Regular dashboard reviews
   - Proactive issue identification

2. **Change Management**
   - Structured deployment process
   - Rollback procedures
   - Change impact assessment

3. **Documentation**
   - Keep runbooks updated
   - Document troubleshooting procedures
   - Maintain architectural decisions

---

## Contributing

### Development Setup

1. **Clone Repository**
   ```bash
   git clone https://github.com/company/etl-framework.git
   cd etl-framework
   ```

2. **Set up Environment**
   ```bash
   python -m venv venv
   source venv/bin/activate
   pip install -r docker/requirements.txt
   pip install -r setup/requirements-ui.txt
   ```

3. **Run Tests**
   ```bash
   python tests/test_runner.py --type all
   ```

### Code Standards

1. **Python Code**
   - Follow PEP 8 style guide
   - Use type hints
   - Write comprehensive docstrings
   - Minimum 80% test coverage

2. **Configuration**
   - Use consistent naming conventions
   - Validate against JSON schema
   - Include comprehensive examples

3. **Documentation**
   - Update documentation with code changes
   - Include usage examples
   - Maintain API documentation

### Contribution Process

1. **Fork and Branch**
   ```bash
   git checkout -b feature/your-feature-name
   ```

2. **Develop and Test**
   ```bash
   # Make changes
   python tests/test_runner.py --type unit
   ```

3. **Submit Pull Request**
   - Descriptive title and description
   - Link to related issues
   - Include test results

### Release Process

1. **Version Tagging**
   ```bash
   git tag -a v1.2.0 -m "Release version 1.2.0"
   git push origin v1.2.0
   ```

2. **Release Notes**
   - Document new features
   - List breaking changes
   - Include migration instructions

3. **Deployment**
   - Automated CI/CD pipeline
   - Staged rollout to environments
   - Post-deployment validation

---

## Support and Resources

### Getting Help

- **Documentation**: https://etl-framework.company.com/docs
- **Issues**: https://github.com/company/etl-framework/issues
- **Slack**: #etl-framework-support
- **Email**: data-platform-team@company.com

### Training Resources

- **User Training**: Monthly workshops for end users
- **Developer Training**: Quarterly deep-dive sessions
- **Best Practices**: Regular tech talks and knowledge sharing

### Community

- **User Group**: Monthly meetups and experience sharing
- **Contributors**: Regular contributor meetings and planning
- **Feedback**: Quarterly feedback surveys and improvement planning

---

## Appendices

### A. Configuration Examples

See `examples/` directory for complete configuration examples covering:
- Simple CSV to database pipeline
- Complex multi-source transformation
- Real-time streaming pipeline
- Data quality focused pipeline

### B. Troubleshooting Checklist

Quick diagnostic steps for common issues:
1. Check pipeline configuration syntax
2. Verify database connectivity
3. Review resource allocation
4. Check data quality results
5. Analyze performance metrics

### C. Migration Checklist

Steps for migrating from Talend:
1. Inventory existing Talend jobs
2. Run migration assessment tool
3. Convert configurations
4. Set up test environment
5. Validate data accuracy
6. Performance testing
7. User acceptance testing
8. Production deployment
9. Post-migration monitoring

### D. Performance Tuning Guide

Detailed performance optimization strategies:
- Spark configuration tuning
- Database optimization techniques
- File processing best practices
- Memory management strategies
- I/O optimization approaches

---

*This documentation is maintained by the Data Platform Team. Last updated: 2024-01-15*

*For the most current version, visit: https://etl-framework.company.com/docs*