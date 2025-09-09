# ==========================================
# Advanced Features & Security Configuration
# ==========================================

# File: etl_framework/security/vault_manager.py
"""
HashiCorp Vault integration for secrets management
"""
import hvac
import os
import logging
from typing import Dict, Any, Optional

logger = logging.getLogger(__name__)

class VaultManager:
    """Secure secrets management using HashiCorp Vault"""
    
    def __init__(self, vault_url: str = None, vault_token: str = None):
        self.vault_url = vault_url or os.getenv('VAULT_ADDR', 'http://vault:8200')
        self.vault_token = vault_token or os.getenv('VAULT_TOKEN')
        self.client = None
        self._initialize_client()
    
    def _initialize_client(self):
        """Initialize Vault client with authentication"""
        try:
            self.client = hvac.Client(url=self.vault_url)
            
            # Authenticate using different methods
            if self.vault_token:
                self.client.token = self.vault_token
            elif os.getenv('VAULT_ROLE_ID') and os.getenv('VAULT_SECRET_ID'):
                # AppRole authentication
                response = self.client.auth.approle.login(
                    role_id=os.getenv('VAULT_ROLE_ID'),
                    secret_id=os.getenv('VAULT_SECRET_ID')
                )
                self.client.token = response['auth']['client_token']
            elif os.getenv('KUBERNETES_SERVICE_ACCOUNT_TOKEN'):
                # Kubernetes authentication
                with open('/var/run/secrets/kubernetes.io/serviceaccount/token', 'r') as f:
                    jwt = f.read()
                response = self.client.auth.kubernetes.login(
                    role=os.getenv('VAULT_K8S_ROLE', 'etl-framework'),
                    jwt=jwt
                )
                self.client.token = response['auth']['client_token']
            
            if not self.client.is_authenticated():
                raise Exception("Failed to authenticate with Vault")
                
            logger.info("Successfully authenticated with Vault")
            
        except Exception as e:
            logger.error(f"Failed to initialize Vault client: {str(e)}")
            raise
    
    def get_secret(self, path: str, key: str = None) -> Any:
        """Retrieve secret from Vault"""
        try:
            response = self.client.secrets.kv.v2.read_secret_version(path=path)
            secret_data = response['data']['data']
            
            if key:
                return secret_data.get(key)
            return secret_data
            
        except Exception as e:
            logger.error(f"Failed to retrieve secret from {path}: {str(e)}")
            raise
    
    def get_database_credentials(self, connection_id: str) -> Dict[str, str]:
        """Get database credentials from Vault"""
        secret_path = f"database/{connection_id}"
        credentials = self.get_secret(secret_path)
        
        return {
            'host': credentials['host'],
            'port': credentials['port'],
            'username': credentials['username'],
            'password': credentials['password'],
            'database': credentials['database']
        }
    
    def store_secret(self, path: str, data: Dict[str, Any]):
        """Store secret in Vault"""
        try:
            self.client.secrets.kv.v2.create_or_update_secret(
                path=path,
                secret=data
            )
            logger.info(f"Successfully stored secret at {path}")
        except Exception as e:
            logger.error(f"Failed to store secret at {path}: {str(e)}")
            raise


# File: etl_framework/security/encryption.py
"""
Data encryption utilities for ETL framework
"""
import base64
import hashlib
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa, padding
from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC
import os
import logging

logger = logging.getLogger(__name__)

class EncryptionManager:
    """Handle data encryption/decryption for sensitive data"""
    
    def __init__(self, master_key: str = None):
        self.master_key = master_key or os.getenv('ETL_MASTER_KEY')
        if not self.master_key:
            raise ValueError("Master key is required for encryption")
        
        self.fernet = self._create_fernet_key()
    
    def _create_fernet_key(self) -> Fernet:
        """Create Fernet encryption key from master key"""
        # Use PBKDF2 to derive key from master key
        kdf = PBKDF2HMAC(
            algorithm=hashes.SHA256(),
            length=32,
            salt=b'etl_framework_salt',  # In production, use random salt
            iterations=100000,
        )
        key = base64.urlsafe_b64encode(kdf.derive(self.master_key.encode()))
        return Fernet(key)
    
    def encrypt_string(self, plaintext: str) -> str:
        """Encrypt string data"""
        encrypted = self.fernet.encrypt(plaintext.encode())
        return base64.urlsafe_b64encode(encrypted).decode()
    
    def decrypt_string(self, ciphertext: str) -> str:
        """Decrypt string data"""
        encrypted_data = base64.urlsafe_b64decode(ciphertext.encode())
        decrypted = self.fernet.decrypt(encrypted_data)
        return decrypted.decode()
    
    def hash_pii(self, pii_data: str, salt: str = None) -> str:
        """Hash PII data for pseudonymization"""
        salt = salt or os.getenv('PII_SALT', 'default_salt')
        combined = f"{pii_data}{salt}"
        return hashlib.sha256(combined.encode()).hexdigest()
    
    def generate_rsa_keypair(self) -> tuple:
        """Generate RSA key pair for asymmetric encryption"""
        private_key = rsa.generate_private_key(
            public_exponent=65537,
            key_size=2048
        )
        public_key = private_key.public_key()
        
        # Serialize keys
        private_pem = private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption()
        )
        
        public_pem = public_key.public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo
        )
        
        return private_pem.decode(), public_pem.decode()


# File: etl_framework/monitoring/metrics_collector.py
"""
Custom metrics collection for ETL framework
"""
import time
import logging
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta
import json
import requests
from dataclasses import dataclass

logger = logging.getLogger(__name__)

@dataclass
class ETLMetric:
    """Data class for ETL metrics"""
    name: str
    value: float
    timestamp: datetime
    labels: Dict[str, str]
    metric_type: str  # counter, gauge, histogram

class MetricsCollector:
    """Collect and export custom ETL metrics"""
    
    def __init__(self, pushgateway_url: str = None):
        self.pushgateway_url = pushgateway_url or "http://prometheus-pushgateway:9091"
        self.metrics: List[ETLMetric] = []
        self.job_name = "etl_framework"
    
    def record_pipeline_duration(self, pipeline_name: str, duration_seconds: float, status: str):
        """Record pipeline execution duration"""
        metric = ETLMetric(
            name="etl_pipeline_duration_seconds",
            value=duration_seconds,
            timestamp=datetime.now(),
            labels={"pipeline": pipeline_name, "status": status},
            metric_type="histogram"
        )
        self.metrics.append(metric)
        logger.info(f"Recorded pipeline duration: {pipeline_name} - {duration_seconds}s")
    
    def record_data_volume(self, pipeline_name: str, stage: str, row_count: int):
        """Record data volume processed"""
        metric = ETLMetric(
            name="etl_data_volume_rows",
            value=float(row_count),
            timestamp=datetime.now(),
            labels={"pipeline": pipeline_name, "stage": stage},
            metric_type="gauge"
        )
        self.metrics.append(metric)
    
    def record_data_quality_result(self, pipeline_name: str, rule_name: str, 
                                 status: str, severity: str):
        """Record data quality check results"""
        value = 1.0 if status == "PASSED" else 0.0
        metric = ETLMetric(
            name="etl_data_quality_status",
            value=value,
            timestamp=datetime.now(),
            labels={
                "pipeline": pipeline_name, 
                "rule": rule_name, 
                "severity": severity
            },
            metric_type="gauge"
        )
        self.metrics.append(metric)
    
    def record_error(self, pipeline_name: str, error_type: str, stage: str = None):
        """Record error occurrence"""
        metric = ETLMetric(
            name="etl_errors_total",
            value=1.0,
            timestamp=datetime.now(),
            labels={
                "pipeline": pipeline_name, 
                "error_type": error_type,
                "stage": stage or "unknown"
            },
            metric_type="counter"
        )
        self.metrics.append(metric)
    
    def push_to_prometheus(self):
        """Push metrics to Prometheus Pushgateway"""
        if not self.metrics:
            return
        
        try:
            # Group metrics by name and labels
            grouped_metrics = {}
            for metric in self.metrics:
                key = (metric.name, tuple(sorted(metric.labels.items())))
                if key not in grouped_metrics:
                    grouped_metrics[key] = []
                grouped_metrics[key].append(metric)
            
            # Create Prometheus format
            prometheus_data = []
            for (metric_name, labels_tuple), metric_list in grouped_metrics.items():
                labels_str = ",".join([f'{k}="{v}"' for k, v in labels_tuple])
                
                for metric in metric_list:
                    if labels_str:
                        line = f'{metric_name}{{{labels_str}}} {metric.value} {int(metric.timestamp.timestamp() * 1000)}'
                    else:
                        line = f'{metric_name} {metric.value} {int(metric.timestamp.timestamp() * 1000)}'
                    prometheus_data.append(line)
            
            # Push to gateway
            url = f"{self.pushgateway_url}/metrics/job/{self.job_name}"
            response = requests.post(
                url,
                data="\n".join(prometheus_data),
                headers={"Content-Type": "text/plain"}
            )
            response.raise_for_status()
            
            logger.info(f"Successfully pushed {len(self.metrics)} metrics to Prometheus")
            self.metrics.clear()
            
        except Exception as e:
            logger.error(f"Failed to push metrics to Prometheus: {str(e)}")
    
    def export_to_database(self, db_manager):
        """Export metrics to control database for historical analysis"""
        try:
            for metric in self.metrics:
                insert_sql = """
                INSERT INTO etl_ctrl.metrics_log 
                (metric_name, metric_value, timestamp, labels, metric_type)
                VALUES (%(name)s, %(value)s, %(timestamp)s, %(labels)s, %(type)s)
                """
                
                params = {
                    'name': metric.name,
                    'value': metric.value,
                    'timestamp': metric.timestamp,
                    'labels': json.dumps(metric.labels),
                    'type': metric.metric_type
                }
                
                db_manager.execute_query(insert_sql, params)
            
            logger.info(f"Exported {len(self.metrics)} metrics to database")
            
        except Exception as e:
            logger.error(f"Failed to export metrics to database: {str(e)}")


# File: etl_framework/advanced/schema_evolution.py
"""
Schema evolution and migration handling
"""
import logging
from typing import Dict, List, Any, Optional, Tuple
from dataclasses import dataclass
import pandas as pd
from sqlalchemy import inspect, text
import json

logger = logging.getLogger(__name__)

@dataclass
class SchemaChange:
    """Represents a schema change"""
    change_type: str  # ADD_COLUMN, DROP_COLUMN, MODIFY_COLUMN, RENAME_COLUMN
    table_name: str
    column_name: str
    new_column_name: Optional[str] = None
    data_type: Optional[str] = None
    nullable: Optional[bool] = None
    default_value: Optional[Any] = None

class SchemaEvolutionManager:
    """Handle schema evolution and backward compatibility"""
    
    def __init__(self, db_manager):
        self.db = db_manager
        self.schema_version_table = "etl_ctrl.schema_versions"
        self._ensure_schema_version_table()
    
    def _ensure_schema_version_table(self):
        """Create schema version tracking table if it doesn't exist"""
        create_sql = """
        CREATE TABLE IF NOT EXISTS etl_ctrl.schema_versions (
            version_id VARCHAR(50) PRIMARY KEY,
            dataset_id VARCHAR(100) NOT NULL,
            table_name VARCHAR(100) NOT NULL,
            schema_definition TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            applied_at TIMESTAMP,
            status VARCHAR(20) DEFAULT 'PENDING',
            INDEX idx_dataset_table (dataset_id, table_name),
            INDEX idx_status (status)
        )
        """
        try:
            self.db.execute_query(create_sql)
        except Exception as e:
            logger.warning(f"Schema version table might already exist: {str(e)}")
    
    def detect_schema_changes(self, dataset_id: str, table_name: str, 
                            new_schema: List[Dict]) -> List[SchemaChange]:
        """Detect schema changes between current and new schema"""
        try:
            # Get current schema from database
            current_schema = self._get_current_schema(table_name)
            changes = []
            
            # Convert schemas to dictionaries for easier comparison
            current_cols = {col['name']: col for col in current_schema}
            new_cols = {col['name']: col for col in new_schema}
            
            # Check for new columns
            for col_name, col_def in new_cols.items():
                if col_name not in current_cols:
                    changes.append(SchemaChange(
                        change_type='ADD_COLUMN',
                        table_name=table_name,
                        column_name=col_name,
                        data_type=col_def.get('type'),
                        nullable=col_def.get('nullable', True),
                        default_value=col_def.get('default')
                    ))
            
            # Check for removed columns
            for col_name in current_cols:
                if col_name not in new_cols:
                    changes.append(SchemaChange(
                        change_type='DROP_COLUMN',
                        table_name=table_name,
                        column_name=col_name
                    ))
            
            # Check for modified columns
            for col_name in current_cols:
                if col_name in new_cols:
                    current_col = current_cols[col_name]
                    new_col = new_cols[col_name]
                    
                    if (current_col.get('type') != new_col.get('type') or
                        current_col.get('nullable') != new_col.get('nullable')):
                        changes.append(SchemaChange(
                            change_type='MODIFY_COLUMN',
                            table_name=table_name,
                            column_name=col_name,
                            data_type=new_col.get('type'),
                            nullable=new_col.get('nullable')
                        ))
            
            logger.info(f"Detected {len(changes)} schema changes for {table_name}")
            return changes
            
        except Exception as e:
            logger.error(f"Failed to detect schema changes: {str(e)}")
            return []
    
    def _get_current_schema(self, table_name: str) -> List[Dict]:
        """Get current schema from database table"""
        try:
            inspector = inspect(self.db.engine)
            columns = inspector.get_columns(table_name)
            
            schema = []
            for col in columns:
                schema.append({
                    'name': col['name'],
                    'type': str(col['type']),
                    'nullable': col['nullable'],
                    'default': col['default']
                })
            
            return schema
            
        except Exception as e:
            logger.warning(f"Could not get current schema for {table_name}: {str(e)}")
            return []
    
    def apply_schema_changes(self, changes: List[SchemaChange], 
                           backup_data: bool = True) -> bool:
        """Apply schema changes to database"""
        try:
            for change in changes:
                if backup_data:
                    self._backup_table_data(change.table_name)
                
                if change.change_type == 'ADD_COLUMN':
                    self._add_column(change)
                elif change.change_type == 'DROP_COLUMN':
                    self._drop_column(change)
                elif change.change_type == 'MODIFY_COLUMN':
                    self._modify_column(change)
                
                logger.info(f"Applied schema change: {change}")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to apply schema changes: {str(e)}")
            return False
    
    def _add_column(self, change: SchemaChange):
        """Add new column to table"""
        sql = f"ALTER TABLE {change.table_name} ADD COLUMN {change.column_name} {change.data_type}"
        
        if not change.nullable:
            sql += " NOT NULL"
        
        if change.default_value is not None:
            sql += f" DEFAULT '{change.default_value}'"
        
        self.db.execute_query(sql)
    
    def _drop_column(self, change: SchemaChange):
        """Drop column from table"""
        sql = f"ALTER TABLE {change.table_name} DROP COLUMN {change.column_name}"
        self.db.execute_query(sql)
    
    def _modify_column(self, change: SchemaChange):
        """Modify existing column"""
        # This is database-specific - MySQL example
        sql = f"ALTER TABLE {change.table_name} MODIFY COLUMN {change.column_name} {change.data_type}"
        
        if not change.nullable:
            sql += " NOT NULL"
        
        self.db.execute_query(sql)
    
    def _backup_table_data(self, table_name: str):
        """Create backup of table data before schema changes"""
        backup_table = f"{table_name}_backup_{int(time.time())}"
        sql = f"CREATE TABLE {backup_table} AS SELECT * FROM {table_name}"
        self.db.execute_query(sql)
        logger.info(f"Created backup table: {backup_table}")
    
    def version_schema(self, dataset_id: str, table_name: str, schema: List[Dict]) -> str:
        """Create new schema version"""
        import uuid
        version_id = str(uuid.uuid4())
        
        insert_sql = """
        INSERT INTO etl_ctrl.schema_versions 
        (version_id, dataset_id, table_name, schema_definition, status)
        VALUES (%(version_id)s, %(dataset_id)s, %(table_name)s, %(schema_def)s, 'PENDING')
        """
        
        params = {
            'version_id': version_id,
            'dataset_id': dataset_id,
            'table_name': table_name,
            'schema_def': json.dumps(schema)
        }
        
        self.db.execute_query(insert_sql, params)
        logger.info(f"Created schema version {version_id} for {table_name}")
        
        return version_id


# File: etl_framework/advanced/data_profiling.py
"""
Automated data profiling and analysis
"""
import pandas as pd
import numpy as np
from typing import Dict, Any, List, Optional
import logging
from datetime import datetime
import json

logger = logging.getLogger(__name__)

class DataProfiler:
    """Generate comprehensive data profiles for datasets"""
    
    def __init__(self, db_manager):
        self.db = db_manager
    
    def profile_dataset(self, table_name: str, sample_size: int = 10000) -> Dict[str, Any]:
        """Generate comprehensive data profile for a dataset"""
        try:
            # Get sample data
            sample_data = self._get_sample_data(table_name, sample_size)
            
            if sample_data.empty:
                logger.warning(f"No data found in table {table_name}")
                return {}
            
            profile = {
                'table_name': table_name,
                'profile_date': datetime.now().isoformat(),
                'total_rows': self.db.get_row_count(table_name),
                'sample_size': len(sample_data),
                'columns': {}
            }
            
            # Profile each column
            for column in sample_data.columns:
                if column.startswith('etl_'):  # Skip ETL metadata columns
                    continue
                    
                col_profile = self._profile_column(sample_data[column], column)
                profile['columns'][column] = col_profile
            
            # Calculate data quality score
            profile['data_quality_score'] = self._calculate_dq_score(profile)
            
            # Store profile in database
            self._store_profile(profile)
            
            logger.info(f"Generated profile for {table_name}: {len(profile['columns'])} columns")
            return profile
            
        except Exception as e:
            logger.error(f"Failed to profile dataset {table_name}: {str(e)}")
            return {}
    
    def _get_sample_data(self, table_name: str, sample_size: int) -> pd.DataFrame:
        """Get sample data from table"""
        query = f"SELECT * FROM {table_name} ORDER BY RAND() LIMIT {sample_size}"
        
        try:
            result = self.db.execute_query(query)
            return pd.DataFrame(result)
        except Exception as e:
            logger.error(f"Failed to get sample data: {str(e)}")
            return pd.DataFrame()
    
    def _profile_column(self, series: pd.Series, column_name: str) -> Dict[str, Any]:
        """Profile individual column"""
        profile = {
            'column_name': column_name,
            'data_type': str(series.dtype),
            'null_count': int(series.isnull().sum()),
            'null_percentage': float(series.isnull().sum() / len(series) * 100),
            'unique_count': int(series.nunique()),
            'unique_percentage': float(series.nunique() / len(series) * 100),
        }
        
        # Numeric column analysis
        if pd.api.types.is_numeric_dtype(series):
            numeric_data = series.dropna()
            if len(numeric_data) > 0:
                profile.update({
                    'min_value': float(numeric_data.min()),
                    'max_value': float(numeric_data.max()),
                    'mean_value': float(numeric_data.mean()),
                    'median_value': float(numeric_data.median()),
                    'std_deviation': float(numeric_data.std()),
                    'quartiles': {
                        'q25': float(numeric_data.quantile(0.25)),
                        'q50': float(numeric_data.quantile(0.50)),
                        'q75': float(numeric_data.quantile(0.75))
                    }
                })
        
        # String column analysis
        elif pd.api.types.is_string_dtype(series) or pd.api.types.is_object_dtype(series):
            string_data = series.dropna().astype(str)
            if len(string_data) > 0:
                profile.update({
                    'min_length': int(string_data.str.len().min()),
                    'max_length': int(string_data.str.len().max()),
                    'avg_length': float(string_data.str.len().mean()),
                    'common_patterns': self._find_common_patterns(string_data)
                })
        
        # Date column analysis
        elif pd.api.types.is_datetime64_any_dtype(series):
            date_data = series.dropna()
            if len(date_data) > 0:
                profile.update({
                    'min_date': date_data.min().isoformat(),
                    'max_date': date_data.max().isoformat(),
                    'date_range_days': (date_data.max() - date_data.min()).days
                })
        
        # Top values
        if series.nunique() <= 100:  # Only for columns with reasonable cardinality
            value_counts = series.value_counts().head(10)
            profile['top_values'] = [
                {'value': str(val), 'count': int(count)} 
                for val, count in value_counts.items()
            ]
        
        # Data quality flags
        profile['quality_flags'] = self._identify_quality_issues(series)
        
        return profile
    
    def _find_common_patterns(self, string_series: pd.Series) -> List[Dict[str, Any]]:
        """Find common patterns in string data"""
        import re
        
        patterns = [
            ('email', r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'),
            ('phone', r'^\+?1?-?\(?[0-9]{3}\)?-?[0-9]{3}-?[0-9]{4}$'),
            ('date_iso', r'^\d{4}-\d{2}-\d{2}$'),
            ('numeric', r'^\d+$'),
            ('alphanumeric', r'^[a-zA-Z0-9]+$'),
        ]
        
        pattern_matches = []
        sample_size = min(1000, len(string_series))
        sample = string_series.sample(n=sample_size)
        
        for pattern_name, pattern_regex in patterns:
            matches = sample.str.match(pattern_regex, na=False).sum()
            if matches > 0:
                pattern_matches.append({
                    'pattern': pattern_name,
                    'matches': int(matches),
                    'percentage': float(matches / sample_size * 100)
                })
        
        return pattern_matches
    
    def _identify_quality_issues(self, series: pd.Series) -> List[str]:
        """Identify potential data quality issues"""
        flags = []
        
        # High null percentage
        null_pct = series.isnull().sum() / len(series) * 100
        if null_pct > 50:
            flags.append('high_null_percentage')
        
        # All values the same
        if series.nunique() == 1:
            flags.append('single_value')
        
        # Potential duplicates (for string columns)
        if pd.api.types.is_string_dtype(series) or pd.api.types.is_object_dtype(series):
            # Check for leading/trailing spaces
            string_data = series.dropna().astype(str)
            if (string_data != string_data.str.strip()).any():
                flags.append('whitespace_issues')
            
            # Check for inconsistent casing
            if len(string_data.str.lower().unique()) < len(string_data.unique()):
                flags.append('case_inconsistency')
        
        # Outliers (for numeric columns)
        if pd.api.types.is_numeric_dtype(series):
            numeric_data = series.dropna()
            if len(numeric_data) > 0:
                q1 = numeric_data.quantile(0.25)
                q3 = numeric_data.quantile(0.75)
                iqr = q3 - q1
                outliers = numeric_data[(numeric_data < q1 - 1.5 * iqr) | 
                                      (numeric_data > q3 + 1.5 * iqr)]
                if len(outliers) / len(numeric_data) > 0.1:  # More than 10% outliers
                    flags.append('many_outliers')
        
        return flags
    
    def _calculate_dq_score(self, profile: Dict[str, Any]) -> float:
        """Calculate overall data quality score (0-100)"""
        total_score = 0
        column_count = len(profile['columns'])
        
        if column_count == 0:
            return 0
        
        for col_name, col_profile in profile['columns'].items():
            col_score = 100
            
            # Deduct for high null percentage
            null_pct = col_profile.get('null_percentage', 0)
            col_score -= min(null_pct, 50)  # Max 50 point deduction
            
            # Deduct for quality flags
            flags = col_profile.get('quality_flags', [])
            col_score -= len(flags) * 10  # 10 points per flag
            
            # Ensure score doesn't go below 0
            col_score = max(0, col_score)
            total_score += col_score
        
        return round(total_score / column_count, 2)
    
    def _store_profile(self, profile: Dict[str, Any]):
        """Store data profile in database"""
        try:
            insert_sql = """
            INSERT INTO etl_ctrl.data_profiles 
            (table_name, profile_date, total_rows, sample_size, data_quality_score, profile_data)
            VALUES (%(table_name)s, %(profile_date)s, %(total_rows)s, %(sample_size)s, %(dq_score)s, %(profile_data)s)
            """
            
            params = {
                'table_name': profile['table_name'],
                'profile_date': profile['profile_date'],
                'total_rows': profile['total_rows'],
                'sample_size': profile['sample_size'],
                'dq_score': profile['data_quality_score'],
                'profile_data': json.dumps(profile)
            }
            
            self.db.execute_query(insert_sql, params)
            logger.info(f"Stored profile for {profile['table_name']}")
            
        except Exception as e:
            logger.error(f"Failed to store profile: {str(e)}")


# File: security/rbac-policy.yaml
# Role-Based Access Control for ETL Framework
apiVersion: v1
kind: ServiceAccount
metadata:
  name: etl-framework-sa
  namespace: etl-framework-prod

---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  namespace: etl-framework-prod
  name: etl-framework-role
rules:
- apiGroups: [""]
  resources: ["pods", "pods/log", "services", "configmaps", "secrets"]
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
- apiGroups: ["apps"]
  resources: ["deployments", "replicasets"]
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
- apiGroups: ["sparkoperator.k8s.io"]
  resources: ["sparkapplications", "scheduledsparkapplications"]
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]

---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: etl-framework-binding
  namespace: etl-framework-prod
subjects:
- kind: ServiceAccount
  name: etl-framework-sa
  namespace: etl-framework-prod
roleRef:
  kind: Role
  name: etl-framework-role
  apiGroup: rbac.authorization.k8s.io

---
# Network Policy for security isolation
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: etl-framework-netpol
  namespace: etl-framework-prod
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: etl-framework
  policyTypes:
  - Ingress
  - Egress
  ingress:
  - from:
    - namespaceSelector:
        matchLabels:
          name: etl-framework-prod
    - podSelector:
        matchLabels:
          app.kubernetes.io/name: etl-framework
    ports:
    - protocol: TCP
      port: 8080
  egress:
  - to:
    - namespaceSelector:
        matchLabels:
          name: etl-framework-prod
  - to: []
    ports:
    - protocol: TCP
      port: 3306  # MySQL
    - protocol: TCP
      port: 1521  # Oracle
    - protocol: TCP
      port: 53    # DNS
    - protocol: UDP
      port: 53    # DNS

---
# Pod Security Policy
apiVersion: policy/v1beta1
kind: PodSecurityPolicy
metadata:
  name: etl-framework-psp
spec:
  privileged: false
  allowPrivilegeEscalation: false
  requiredDropCapabilities:
    - ALL
  volumes:
    - 'configMap'
    - 'emptyDir'
    - 'projected'
    - 'secret'
    - 'downwardAPI'
    - 'persistentVolumeClaim'
  runAsUser:
    rule: 'MustRunAsNonRoot'
  seLinux:
    rule: 'RunAsAny'
  fsGroup:
    rule: 'RunAsAny'
