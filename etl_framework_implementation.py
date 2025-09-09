# ==========================================
# ETL Framework Implementation
# ==========================================

# File: etl_framework/config/schema_validator.py
"""
Configuration schema validation and loading
"""
import yaml
import json
from jsonschema import validate, ValidationError
from pathlib import Path
from typing import Dict, Any, List
import logging

logger = logging.getLogger(__name__)

class ConfigValidator:
    """Validates and loads ETL pipeline configurations"""
    
    SCHEMA = {
        "type": "object",
        "required": ["dataset", "source", "target", "schema", "business_logic"],
        "properties": {
            "dataset": {
                "type": "object",
                "required": ["id", "domain", "name", "owner_email"],
                "properties": {
                    "id": {"type": "string", "pattern": "^[a-z0-9_]+$"},
                    "domain": {"type": "string"},
                    "name": {"type": "string"},
                    "description": {"type": "string"},
                    "owner_email": {"type": "string", "format": "email"}
                }
            },
            "source": {
                "type": "object",
                "required": ["type", "landing_path", "file_pattern"],
                "properties": {
                    "type": {"type": "string", "enum": ["csv"]},
                    "landing_path": {"type": "string"},
                    "file_pattern": {"type": "string"},
                    "delimiter": {"type": "string", "default": ","},
                    "header": {"type": "boolean", "default": True},
                    "encoding": {"type": "string", "default": "utf-8"}
                }
            },
            "target": {
                "type": "object",
                "required": ["database", "connection_id"],
                "properties": {
                    "database": {"type": "string", "enum": ["mysql", "oracle"]},
                    "connection_id": {"type": "string"},
                    "schema": {"type": "string"}
                }
            },
            "schema": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["name", "type"],
                    "properties": {
                        "name": {"type": "string"},
                        "type": {"type": "string", "enum": ["string", "integer", "decimal", "date", "timestamp", "boolean"]},
                        "nullable": {"type": "boolean", "default": True}
                    }
                }
            }
        }
    }
    
    @classmethod
    def load_config(cls, config_path: str) -> Dict[str, Any]:
        """Load and validate configuration from YAML file"""
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            
            # Validate against schema
            validate(instance=config, schema=cls.SCHEMA)
            
            # Apply defaults
            config = cls._apply_defaults(config)
            
            logger.info(f"Loaded configuration for dataset: {config['dataset']['id']}")
            return config
            
        except ValidationError as e:
            logger.error(f"Configuration validation failed: {e.message}")
            raise
        except Exception as e:
            logger.error(f"Failed to load configuration: {str(e)}")
            raise
    
    @classmethod
    def _apply_defaults(cls, config: Dict[str, Any]) -> Dict[str, Any]:
        """Apply default values to configuration"""
        # Set default table names if not provided
        dataset_id = config['dataset']['id']
        
        if 'tables' not in config:
            config['tables'] = {}
        
        tables = config['tables']
        if 'raw' not in tables:
            tables['raw'] = {'name': f"raw_{dataset_id}"}
        if 'cur' not in tables:
            tables['cur'] = {'name': f"cur_{dataset_id}"}
        if 'gold' not in tables:
            tables['gold'] = {'name': f"gold_{dataset_id}_summary"}
        
        # Set default schedule if not provided
        if 'schedule' not in config:
            config['schedule'] = {
                'cron': '0 6 * * *',
                'catchup': False,
                'max_active_runs': 1,
                'retries': 2,
                'retry_delay_minutes': 5
            }
        
        return config


# File: etl_framework/core/database_manager.py
"""
Database connection and operations management
"""
import sqlalchemy as sa
from sqlalchemy.orm import sessionmaker
from airflow.hooks.base import BaseHook
from contextlib import contextmanager
import pandas as pd
from typing import Dict, Any, List, Generator
import logging

logger = logging.getLogger(__name__)

class DatabaseManager:
    """Manages database connections and operations"""
    
    def __init__(self, connection_id: str, database_type: str):
        self.connection_id = connection_id
        self.database_type = database_type
        self._engine = None
    
    @property
    def engine(self):
        """Get SQLAlchemy engine with lazy initialization"""
        if self._engine is None:
            conn = BaseHook.get_connection(self.connection_id)
            
            if self.database_type == 'mysql':
                connection_string = f"mysql+pymysql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
            elif self.database_type == 'oracle':
                connection_string = f"oracle+cx_oracle://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
            else:
                raise ValueError(f"Unsupported database type: {self.database_type}")
            
            self._engine = sa.create_engine(
                connection_string,
                pool_size=10,
                max_overflow=20,
                pool_recycle=3600,
                echo=False
            )
        
        return self._engine
    
    @contextmanager
    def get_session(self) -> Generator[sa.orm.Session, None, None]:
        """Get database session with automatic cleanup"""
        Session = sessionmaker(bind=self.engine)
        session = Session()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()
    
    def execute_query(self, query: str, params: Dict[str, Any] = None) -> List[Dict]:
        """Execute query and return results"""
        with self.engine.connect() as conn:
            result = conn.execute(sa.text(query), params or {})
            return [dict(row) for row in result]
    
    def insert_dataframe(self, df: pd.DataFrame, table_name: str, if_exists: str = 'append'):
        """Insert pandas DataFrame into database table"""
        df.to_sql(
            table_name,
            self.engine,
            if_exists=if_exists,
            index=False,
            method='multi',
            chunksize=10000
        )
        logger.info(f"Inserted {len(df)} rows into {table_name}")
    
    def table_exists(self, table_name: str) -> bool:
        """Check if table exists"""
        inspector = sa.inspect(self.engine)
        return table_name in inspector.get_table_names()
    
    def get_row_count(self, table_name: str, where_clause: str = None) -> int:
        """Get row count for table with optional where clause"""
        query = f"SELECT COUNT(*) as cnt FROM {table_name}"
        if where_clause:
            query += f" WHERE {where_clause}"
        
        result = self.execute_query(query)
        return result[0]['cnt']


# File: etl_framework/core/run_manager.py
"""
Run management and audit logging
"""
import uuid
from datetime import datetime, date
from typing import Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)

class RunManager:
    """Manages ETL run lifecycle and audit logging"""
    
    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager
    
    def start_run(self, dag_id: str, dataset_name: str, source_file_path: str = None) -> str:
        """Start new ETL run and return run_id"""
        run_id = f"{dataset_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
        batch_id = f"BATCH_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        insert_sql = """
        INSERT INTO etl_ctrl.run_ledger 
        (run_id, dag_id, dataset_name, batch_id, run_date, start_time, status, source_file_path)
        VALUES (%(run_id)s, %(dag_id)s, %(dataset_name)s, %(batch_id)s, %(run_date)s, %(start_time)s, 'RUNNING', %(source_file_path)s)
        """
        
        params = {
            'run_id': run_id,
            'dag_id': dag_id,
            'dataset_name': dataset_name,
            'batch_id': batch_id,
            'run_date': date.today(),
            'start_time': datetime.now(),
            'source_file_path': source_file_path
        }
        
        self.db.execute_query(insert_sql, params)
        logger.info(f"Started run {run_id} for dataset {dataset_name}")
        
        return run_id
    
    def update_run_status(self, run_id: str, status: str, **kwargs):
        """Update run status and metrics"""
        update_fields = ['status = %(status)s', 'updated_at = %(updated_at)s']
        params = {
            'run_id': run_id,
            'status': status,
            'updated_at': datetime.now()
        }
        
        # Add optional fields
        for field in ['end_time', 'raw_row_count', 'cur_row_count', 'gold_row_count', 'error_message', 'source_file_size']:
            if field in kwargs:
                update_fields.append(f"{field} = %({field})s")
                params[field] = kwargs[field]
        
        update_sql = f"""
        UPDATE etl_ctrl.run_ledger 
        SET {', '.join(update_fields)}
        WHERE run_id = %(run_id)s
        """
        
        self.db.execute_query(update_sql, params)
        logger.info(f"Updated run {run_id} status to {status}")
    
    def log_lineage(self, run_id: str, source_name: str, target_name: str, 
                   transformation_type: str, row_count: int = None, 
                   source_type: str = 'TABLE', target_type: str = 'TABLE'):
        """Log data lineage information"""
        lineage_id = f"{run_id}_{source_name}_{target_name}_{uuid.uuid4().hex[:8]}"
        
        insert_sql = """
        INSERT INTO etl_ctrl.lineage_edges 
        (lineage_id, run_id, source_type, source_name, target_type, target_name, transformation_type, row_count)
        VALUES (%(lineage_id)s, %(run_id)s, %(source_type)s, %(source_name)s, %(target_type)s, %(target_name)s, %(transformation_type)s, %(row_count)s)
        """
        
        params = {
            'lineage_id': lineage_id,
            'run_id': run_id,
            'source_type': source_type,
            'source_name': source_name,
            'target_type': target_type,
            'target_name': target_name,
            'transformation_type': transformation_type,
            'row_count': row_count
        }
        
        self.db.execute_query(insert_sql, params)
        logger.info(f"Logged lineage: {source_name} -> {target_name}")
    
    def get_run_info(self, run_id: str) -> Dict[str, Any]:
        """Get run information"""
        query = "SELECT * FROM etl_ctrl.run_ledger WHERE run_id = %(run_id)s"
        result = self.db.execute_query(query, {'run_id': run_id})
        return result[0] if result else None


# File: etl_framework/spark/spark_processor.py
"""
Spark-based data processing jobs
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging
from typing import Dict, Any, List

logger = logging.getLogger(__name__)

class SparkDataProcessor:
    """Spark-based data processing for ETL operations"""
    
    def __init__(self, app_name: str = "ETL_Framework"):
        self.spark = SparkSession.builder \
            .appName(app_name) \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .getOrCreate()
        
        # Set log level
        self.spark.sparkContext.setLogLevel("WARN")
    
    def read_csv(self, file_path: str, schema_config: List[Dict], source_config: Dict) -> DataFrame:
        """Read CSV file with schema validation"""
        # Build Spark schema from configuration
        spark_schema = self._build_spark_schema(schema_config)
        
        df = self.spark.read \
            .option("header", source_config.get('header', True)) \
            .option("delimiter", source_config.get('delimiter', ',')) \
            .option("encoding", source_config.get('encoding', 'utf-8')) \
            .option("multiline", "true") \
            .option("escape", '"') \
            .schema(spark_schema) \
            .csv(file_path)
        
        # Add ETL metadata columns
        df = df.withColumn("etl_load_ts", current_timestamp()) \
               .withColumn("etl_source_file", lit(file_path)) \
               .withColumn("etl_row_number", monotonically_increasing_id())
        
        logger.info(f"Read {df.count()} rows from {file_path}")
        return df
    
    def write_to_database(self, df: DataFrame, table_name: str, 
                         connection_config: Dict, mode: str = "append"):
        """Write DataFrame to database"""
        # Database connection properties
        if connection_config['database'] == 'mysql':
            url = f"jdbc:mysql://{connection_config['host']}:{connection_config['port']}/{connection_config['database_name']}"
            driver = "com.mysql.cj.jdbc.Driver"
        elif connection_config['database'] == 'oracle':
            url = f"jdbc:oracle:thin:@{connection_config['host']}:{connection_config['port']}:{connection_config['service_name']}"
            driver = "oracle.jdbc.driver.OracleDriver"
        
        properties = {
            "user": connection_config['username'],
            "password": connection_config['password'],
            "driver": driver,
            "fetchsize": "10000",
            "batchsize": "10000"
        }
        
        # Write with partitioning for better performance
        df.write \
          .mode(mode) \
          .option("numPartitions", "4") \
          .jdbc(url, table_name, properties=properties)
        
        row_count = df.count()
        logger.info(f"Written {row_count} rows to {table_name}")
        return row_count
    
    def transform_to_curated(self, raw_df: DataFrame, config: Dict) -> DataFrame:
        """Transform raw data to curated format"""
        df = raw_df
        
        # Apply type conversions
        df = self._apply_type_conversions(df, config['schema'])
        
        # Apply transformations
        if 'transformations' in config:
            df = self._apply_transformations(df, config['transformations'])
        
        # Apply business logic
        business_logic = config['business_logic']
        
        # Deduplication
        if 'deduplication_strategy' in business_logic:
            df = self._apply_deduplication(df, business_logic)
        
        # SCD processing
        if business_logic.get('scd_type') == 'SCD2':
            df = self._apply_scd2(df, business_logic)
        
        # Add CUR metadata
        df = df.withColumn("effective_date", current_date()) \
               .withColumn("is_current", lit(True)) \
               .withColumn("created_date", current_timestamp()) \
               .withColumn("modified_date", current_timestamp())
        
        logger.info(f"Transformed data with {df.count()} rows")
        return df
    
    def create_aggregations(self, cur_df: DataFrame, aggregation_config: List[Dict]) -> DataFrame:
        """Create aggregated data for GOLD layer"""
        results = []
        
        for agg_config in aggregation_config:
            group_cols = agg_config['group_by']
            measures = agg_config['measures']
            
            # Build aggregation expressions
            agg_exprs = []
            for measure in measures:
                agg_exprs.append(expr(measure['expression']).alias(measure['name']))
            
            agg_df = cur_df.groupBy(group_cols).agg(*agg_exprs)
            
            # Add metadata
            agg_df = agg_df.withColumn("created_date", current_timestamp()) \
                           .withColumn("etl_batch_id", lit("CURRENT_BATCH"))
            
            results.append(agg_df)
        
        # Union all aggregations if multiple
        if len(results) > 1:
            final_df = results[0]
            for df in results[1:]:
                final_df = final_df.union(df)
        else:
            final_df = results[0]
        
        logger.info(f"Created aggregations with {final_df.count()} rows")
        return final_df
    
    def _build_spark_schema(self, schema_config: List[Dict]) -> StructType:
        """Build Spark schema from configuration"""
        fields = []
        
        for col_config in schema_config:
            name = col_config['name']
            col_type = col_config['type']
            nullable = col_config.get('nullable', True)
            
            # Map configuration types to Spark types
            type_mapping = {
                'string': StringType(),
                'integer': IntegerType(),
                'decimal': DecimalType(precision=col_config.get('precision', 10), 
                                     scale=col_config.get('scale', 2)),
                'date': DateType(),
                'timestamp': TimestampType(),
                'boolean': BooleanType()
            }
            
            spark_type = type_mapping.get(col_type, StringType())
            fields.append(StructField(name, spark_type, nullable))
        
        return StructType(fields)
    
    def _apply_type_conversions(self, df: DataFrame, schema_config: List[Dict]) -> DataFrame:
        """Apply type conversions to DataFrame"""
        for col_config in schema_config:
            col_name = col_config['name']
            col_type = col_config['type']
            
            if col_type == 'date':
                date_format = col_config.get('format', 'yyyy-MM-dd')
                df = df.withColumn(col_name, to_date(col(col_name), date_format))
            elif col_type == 'timestamp':
                timestamp_format = col_config.get('format', 'yyyy-MM-dd HH:mm:ss')
                df = df.withColumn(col_name, to_timestamp(col(col_name), timestamp_format))
            elif col_type == 'integer':
                df = df.withColumn(col_name, col(col_name).cast(IntegerType()))
            elif col_type == 'decimal':
                precision = col_config.get('precision', 10)
                scale = col_config.get('scale', 2)
                df = df.withColumn(col_name, col(col_name).cast(DecimalType(precision, scale)))
        
        return df
    
    def _apply_transformations(self, df: DataFrame, transformations: List[Dict]) -> DataFrame:
        """Apply configured transformations"""
        for transform in transformations:
            transform_type = transform['type']
            
            if transform_type == 'lookup':
                # Apply lookup/mapping transformation
                mapping = transform['mapping']
                col_name = transform['column']
                
                # Create mapping expression
                mapping_expr = when(col(col_name).isNull(), None)
                for key, value in mapping.items():
                    mapping_expr = mapping_expr.when(col(col_name) == key, value)
                mapping_expr = mapping_expr.otherwise(col(col_name))
                
                df = df.withColumn(col_name, mapping_expr)
                
            elif transform_type == 'derived':
                # Create derived column
                target_col = transform['target_column']
                expression = transform['expression']
                df = df.withColumn(target_col, expr(expression))
        
        return df
    
    def _apply_deduplication(self, df: DataFrame, business_logic: Dict) -> DataFrame:
        """Apply deduplication strategy"""
        strategy = business_logic['deduplication_strategy']
        primary_keys = business_logic['primary_keys']
        
        if strategy == 'last_occurrence':
            # Keep last occurrence based on etl_row_number
            window_spec = Window.partitionBy(primary_keys).orderBy(desc("etl_row_number"))
            df = df.withColumn("row_rank", row_number().over(window_spec)) \
                   .filter(col("row_rank") == 1) \
                   .drop("row_rank")
        
        return df
    
    def _apply_scd2(self, df: DataFrame, business_logic: Dict) -> DataFrame:
        """Apply SCD Type 2 logic (simplified version)"""
        # This is a simplified SCD2 implementation
        # In production, you'd need to compare with existing data
        
        business_keys = business_logic['business_keys']
        
        # Add SCD2 columns
        df = df.withColumn("effective_date", current_date()) \
               .withColumn("expiry_date", lit(None).cast(DateType())) \
               .withColumn("is_current", lit(True))
        
        # Generate surrogate key (simplified)
        df = df.withColumn("surrogate_key", monotonically_increasing_id())
        
        return df
    
    def cleanup(self):
        """Clean up Spark session"""
        self.spark.stop()


# File: etl_framework/quality/dq_engine.py
"""
Data Quality validation engine
"""
import pandas as pd
from typing import Dict, Any, List, Tuple
import logging
from datetime import datetime
import uuid

logger = logging.getLogger(__name__)

class DataQualityEngine:
    """Data Quality validation and reporting"""
    
    def __init__(self, db_manager):
        self.db = db_manager
    
    def execute_dq_checks(self, run_id: str, dataset_id: str, 
                         dq_rules: List[Dict], table_name: str) -> Tuple[bool, List[Dict]]:
        """Execute all DQ checks for a dataset"""
        results = []
        critical_failures = 0
        
        for rule in dq_rules:
            try:
                result = self._execute_single_rule(run_id, dataset_id, rule, table_name)
                results.append(result)
                
                # Track critical failures
                if result['status'] == 'FAILED' and rule['severity'] == 'critical':
                    critical_failures += 1
                    
            except Exception as e:
                logger.error(f"Failed to execute DQ rule {rule['name']}: {str(e)}")
                # Log failure result
                failure_result = {
                    'rule_name': rule['name'],
                    'status': 'FAILED',
                    'error_details': str(e),
                    'severity': rule['severity']
                }
                results.append(failure_result)
                if rule['severity'] == 'critical':
                    critical_failures += 1
        
        # Store results in database
        self._store_dq_results(results, run_id, dataset_id)
        
        # Return overall success status
        overall_success = critical_failures == 0
        logger.info(f"DQ checks completed. Success: {overall_success}, Critical failures: {critical_failures}")
        
        return overall_success, results
    
    def _execute_single_rule(self, run_id: str, dataset_id: str, 
                           rule: Dict, table_name: str) -> Dict:
        """Execute single DQ rule"""
        start_time = datetime.now()
        rule_type = rule['type']
        rule_name = rule['name']
        
        try:
            if rule_type == 'row_count':
                result = self._check_row_count(rule, table_name)
            elif rule_type == 'non_null':
                result = self._check_non_null(rule, table_name)
            elif rule_type == 'range':
                result = self._check_range(rule, table_name)
            elif rule_type == 'uniqueness':
                result = self._check_uniqueness(rule, table_name)
            else:
                raise ValueError(f"Unknown DQ rule type: {rule_type}")
            
            execution_time = (datetime.now() - start_time).total_seconds() * 1000
            
            return {
                'run_id': run_id,
                'rule_name': rule_name,
                'dataset_id': dataset_id,
                'status': result['status'],
                'expected_value': result.get('expected_value'),
                'actual_value': result.get('actual_value'),
                'error_details': result.get('error_details'),
                'execution_time_ms': int(execution_time),
                'severity': rule['severity']
            }
            
        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds() * 1000
            return {
                'run_id': run_id,
                'rule_name': rule_name,
                'dataset_id': dataset_id,
                'status': 'FAILED',
                'error_details': str(e),
                'execution_time_ms': int(execution_time),
                'severity': rule['severity']
            }
    
    def _check_row_count(self, rule: Dict, table_name: str) -> Dict:
        """Check row count against expected ranges"""
        config = rule['config']
        min_rows = config.get('min_rows', 0)
        max_variance_percent = config.get('max_variance_percent', 100)
        
        # Get current row count
        current_count = self.db.get_row_count(table_name)
        
        # Get historical average for comparison (simplified)
        historical_query = f"""
        SELECT AVG(raw_row_count) as avg_count 
        FROM etl_ctrl.run_ledger 
        WHERE dataset_name = (SELECT dataset_name FROM etl_ctrl.run_ledger WHERE run_id LIKE '%{table_name.split('_')[1]}%' LIMIT 1)
        AND status = 'SUCCESS' 
        AND run_date > DATE_SUB(CURRENT_DATE, INTERVAL 30 DAY)
        """
        
        try:
            historical_result = self.db.execute_query(historical_query)
            historical_avg = historical_result[0]['avg_count'] if historical_result[0]['avg_count'] else current_count
        except:
            historical_avg = current_count
        
        # Check minimum rows
        if current_count < min_rows:
            return {
                'status': 'FAILED',
                'expected_value': f"min {min_rows}",
                'actual_value': str(current_count),
                'error_details': f"Row count {current_count} below minimum {min_rows}"
            }
        
        # Check variance
        if historical_avg > 0:
            variance_percent = abs(current_count - historical_avg) / historical_avg * 100
            if variance_percent > max_variance_percent:
                return {
                    'status': 'FAILED',
                    'expected_value': f"within {max_variance_percent}% of {historical_avg}",
                    'actual_value': f"{current_count} ({variance_percent:.1f}% variance)",
                    'error_details': f"Row count variance {variance_percent:.1f}% exceeds threshold {max_variance_percent}%"
                }
        
        return {
            'status': 'PASSED',
            'expected_value': f"min {min_rows}, variance < {max_variance_percent}%",
            'actual_value': str(current_count)
        }
    
    def _check_non_null(self, rule: Dict, table_name: str) -> Dict:
        """Check for null values in required columns"""
        columns = rule.get('columns', [rule.get('column')])
        failed_columns = []
        
        for column in columns:
            query = f"SELECT COUNT(*) as null_count FROM {table_name} WHERE {column} IS NULL"
            result = self.db.execute_query(query)
            null_count = result[0]['null_count']
            
            if null_count > 0:
                failed_columns.append(f"{column}: {null_count} nulls")
        
        if failed_columns:
            return {
                'status': 'FAILED',
                'expected_value': '0 null values',
                'actual_value': ', '.join(failed_columns),
                'error_details': f"Null values found in required columns: {', '.join(failed_columns)}"
            }
        
        return {
            'status': 'PASSED',
            'expected_value': '0 null values',
            'actual_value': '0 null values'
        }
    
    def _check_range(self, rule: Dict, table_name: str) -> Dict:
        """Check if values are within expected range"""
        column = rule['column']
        config = rule['config']
        min_value = config.get('min_value')
        max_value = config.get('max_value')
        
        conditions = []
        if min_value is not None:
            conditions.append(f"{column} < {min_value}")
        if max_value is not None:
            conditions.append(f"{column} > {max_value}")
        
        if not conditions:
            return {'status': 'PASSED', 'expected_value': 'No range constraints', 'actual_value': 'N/A'}
        
        query = f"SELECT COUNT(*) as violation_count FROM {table_name} WHERE {' OR '.join(conditions)}"
        result = self.db.execute_query(query)
        violation_count = result[0]['violation_count']
        
        if violation_count > 0:
            return {
                'status': 'FAILED',
                'expected_value': f"values between {min_value} and {max_value}",
                'actual_value': f"{violation_count} violations",
                'error_details': f"{violation_count} values outside range [{min_value}, {max_value}]"
            }
        
        return {
            'status': 'PASSED',
            'expected_value': f"values between {min_value} and {max_value}",
            'actual_value': '0 violations'
        }
    
    def _check_uniqueness(self, rule: Dict, table_name: str) -> Dict:
        """Check for duplicate values"""
        column = rule['column']
        
        query = f"""
        SELECT COUNT(*) as duplicate_count 
        FROM (
            SELECT {column}, COUNT(*) as cnt 
            FROM {table_name} 
            WHERE {column} IS NOT NULL 
            GROUP BY {column} 
            HAVING COUNT(*) > 1
        ) duplicates
        """
        
        result = self.db.execute_query(query)
        duplicate_count = result[0]['duplicate_count']
        
        if duplicate_count > 0:
            return {
                'status': 'FAILED',
                'expected_value': 'unique values',
                'actual_value': f"{duplicate_count} duplicate values",
                'error_details': f"{duplicate_count} duplicate values found in {column}"
            }
        
        return {
            'status': 'PASSED',
            'expected_value': 'unique values',
            'actual_value': 'all unique'
        }
    
    def _store_dq_results(self, results: List[Dict], run_id: str, dataset_id: str):
        """Store DQ results in database"""
        for result in results:
            result_id = f"{run_id}_{result['rule_name']}_{uuid.uuid4().hex[:8]}"
            
            insert_sql = """
            INSERT INTO etl_ctrl.dq_results 
            (result_id, run_id, rule_id, dataset_id, rule_name, expected_value, 
             actual_value, status, error_details, execution_time_ms)
            VALUES (%(result_id)s, %(run_id)s, %(rule_id)s, %(dataset_id)s, %(rule_name)s, 
                    %(expected_value)s, %(actual_value)s, %(status)s, %(error_details)s, %(execution_time_ms)s)
            """
            
            params = {
                'result_id': result_id,
                'run_id': run_id,
                'rule_id': f"{dataset_id}_{result['rule_name']}",
                'dataset_id': dataset_id,
                'rule_name': result['rule_name'],
                'expected_value': result.get('expected_value'),
                'actual_value': result.get('actual_value'),
                'status': result['status'],
                'error_details': result.get('error_details'),
                'execution_time_ms': result.get('execution_time_ms', 0)
            }
            
            self.db.execute_query(insert_sql, params)
        
        logger.info(f"Stored {len(results)} DQ results for run {run_id}")


# File: etl_framework/airflow/dag_factory.py
"""
Dynamic DAG generation from configuration
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.operators.email import EmailOperator
from datetime import datetime, timedelta
import os
from pathlib import Path
import logging

logger = logging.getLogger(__name__)

def create_etl_dag(config: Dict[str, Any]) -> DAG:
    """Create Airflow DAG from configuration"""
    
    dataset_id = config['dataset']['id']
    schedule_config = config.get('schedule', {})
    
    # DAG default arguments
    default_args = {
        'owner': 'etl_framework',
        'depends_on_past': False,
        'start_date': datetime(2024, 1, 1),
        'email_on_failure': config.get('notifications', {}).get('on_failure', True),
        'email_on_retry': False,
        'retries': schedule_config.get('retries', 2),
        'retry_delay': timedelta(minutes=schedule_config.get('retry_delay_minutes', 5)),
        'email': config.get('notifications', {}).get('recipients', [])
    }
    
    # Create DAG
    dag = DAG(
        dag_id=f"etl_{dataset_id}",
        default_args=default_args,
        description=config['dataset'].get('description', f"ETL pipeline for {dataset_id}"),
        schedule_interval=schedule_config.get('cron', '0 6 * * *'),
        catchup=schedule_config.get('catchup', False),
        max_active_runs=schedule_config.get('max_active_runs', 1),
        tags=['etl', 'framework', config['dataset']['domain']]
    )
    
    # File sensor task
    file_sensor = FileSensor(
        task_id='wait_for_file',
        filepath=config['source']['landing_path'],
        fs_conn_id='fs_default',
        poke_interval=60,
        timeout=3600,
        dag=dag
    )
    
    # File processing task
    process_file_task = PythonOperator(
        task_id='process_csv_file',
        python_callable=process_csv_file,
        op_kwargs={'config': config},
        dag=dag
    )
    
    # Raw data loading task
    load_raw_task = PythonOperator(
        task_id='load_raw_data',
        python_callable=load_raw_data,
        op_kwargs={'config': config},
        dag=dag
    )
    
    # Data quality checks task
    dq_checks_task = PythonOperator(
        task_id='data_quality_checks',
        python_callable=run_data_quality_checks,
        op_kwargs={'config': config},
        dag=dag
    )
    
    # Transform to curated task
    transform_task = PythonOperator(
        task_id='transform_to_curated',
        python_callable=transform_to_curated,
        op_kwargs={'config': config},
        dag=dag
    )
    
    # Load aggregated data task (conditional)
    if config.get('aggregations'):
        load_gold_task = PythonOperator(
            task_id='load_gold_data',
            python_callable=load_gold_data,
            op_kwargs={'config': config},
            dag=dag
        )
    
    # Archive file task
    archive_task = BashOperator(
        task_id='archive_file',
        bash_command=f"""
        source_path="{config['source']['landing_path']}"
        archive_path="{config['source'].get('archive_path', '/data/archive')}"
        mkdir -p "$archive_path"
        mv "$source_path"/* "$archive_path/"
        """,
        dag=dag
    )
    
    # Notification task (on failure)
    notify_failure_task = EmailOperator(
        task_id='notify_failure',
        to=config.get('notifications', {}).get('recipients', []),
        subject=f"ETL Pipeline Failed: {dataset_id}",
        html_content="""
        <h3>ETL Pipeline Failure</h3>
        <p>Dataset: {{ params.dataset_id }}</p>
        <p>Run ID: {{ ti.xcom_pull(task_ids='process_csv_file', key='run_id') }}</p>
        <p>Failure Time: {{ ts }}</p>
        <p>Please check the logs for more details.</p>
        """,
        params={'dataset_id': dataset_id},
        trigger_rule='one_failed',
        dag=dag
    )
    
    # Set task dependencies
    if config.get('aggregations'):
        file_sensor >> process_file_task >> load_raw_task >> dq_checks_task >> transform_task >> load_gold_task >> archive_task
        [load_raw_task, dq_checks_task, transform_task, load_gold_task] >> notify_failure_task
    else:
        file_sensor >> process_file_task >> load_raw_task >> dq_checks_task >> transform_task >> archive_task
        [load_raw_task, dq_checks_task, transform_task] >> notify_failure_task
    
    return dag


# Task function implementations
def process_csv_file(config: Dict[str, Any], **context):
    """Process CSV file and initialize run"""
    from etl_framework.core.database_manager import DatabaseManager
    from etl_framework.core.run_manager import RunManager
    
    # Initialize managers
    db_manager = DatabaseManager(
        connection_id=config['target']['connection_id'],
        database_type=config['target']['database']
    )
    run_manager = RunManager(db_manager)
    
    # Start run
    dag_id = context['dag'].dag_id
    dataset_name = config['dataset']['id']
    
    # Find source file
    landing_path = Path(config['source']['landing_path'])
    file_pattern = config['source']['file_pattern']
    
    matching_files = list(landing_path.glob(file_pattern))
    if not matching_files:
        raise FileNotFoundError(f"No files matching pattern {file_pattern} in {landing_path}")
    
    source_file = str(matching_files[0])  # Take first matching file
    
    # Start run
    run_id = run_manager.start_run(dag_id, dataset_name, source_file)
    
    # Store run_id for other tasks
    context['ti'].xcom_push(key='run_id', value=run_id)
    context['ti'].xcom_push(key='source_file', value=source_file)
    
    return run_id


def load_raw_data(config: Dict[str, Any], **context):
    """Load CSV data into raw table using Spark"""
    from etl_framework.spark.spark_processor import SparkDataProcessor
    from etl_framework.core.database_manager import DatabaseManager
    from etl_framework.core.run_manager import RunManager
    
    # Get run context
    run_id = context['ti'].xcom_pull(task_ids='process_csv_file', key='run_id')
    source_file = context['ti'].xcom_pull(task_ids='process_csv_file', key='source_file')
    
    # Initialize components
    spark_processor = SparkDataProcessor("ETL_Raw_Load")
    db_manager = DatabaseManager(
        connection_id=config['target']['connection_id'],
        database_type=config['target']['database']
    )
    run_manager = RunManager(db_manager)
    
    try:
        # Read CSV with Spark
        df = spark_processor.read_csv(source_file, config['schema'], config['source'])
        
        # Add batch metadata
        df = df.withColumn("etl_batch_id", lit(run_id))
        
        # Write to raw table
        raw_table = config['tables']['raw']['name']
        connection_config = {
            'database': config['target']['database'],
            'host': 'db_host',  # Get from Airflow connection
            'port': 3306,
            'database_name': config['target'].get('schema', 'default'),
            'username': 'user',  # Get from Airflow connection
            'password': 'pass'   # Get from Airflow connection
        }
        
        row_count = spark_processor.write_to_database(df, raw_table, connection_config)
        
        # Update run status
        run_manager.update_run_status(run_id, 'RAW_LOADED', raw_row_count=row_count)
        
        # Log lineage
        run_manager.log_lineage(
            run_id=run_id,
            source_name=source_file,
            target_name=raw_table,
            transformation_type='LOAD',
            source_type='FILE',
            row_count=row_count
        )
        
        return row_count
        
    except Exception as e:
        run_manager.update_run_status(run_id, 'FAILED', error_message=str(e))
        raise
    finally:
        spark_processor.cleanup()


def run_data_quality_checks(config: Dict[str, Any], **context):
    """Execute data quality checks"""
    from etl_framework.quality.dq_engine import DataQualityEngine
    from etl_framework.core.database_manager import DatabaseManager
    from etl_framework.core.run_manager import RunManager
    
    # Get run context
    run_id = context['ti'].xcom_pull(task_ids='process_csv_file', key='run_id')
    
    # Initialize components
    db_manager = DatabaseManager(
        connection_id=config['target']['connection_id'],
        database_type=config['target']['database']
    )
    run_manager = RunManager(db_manager)
    dq_engine = DataQualityEngine(db_manager)
    
    try:
        # Get DQ rules from config
        dq_rules = config.get('data_quality', [])
        
        if not dq_rules:
            logger.info("No DQ rules configured, skipping checks")
            return True
        
        # Execute DQ checks
        raw_table = config['tables']['raw']['name']
        dataset_id = config['dataset']['id']
        
        success, results = dq_engine.execute_dq_checks(run_id, dataset_id, dq_rules, raw_table)
        
        if not success:
            run_manager.update_run_status(run_id, 'DQ_FAILED', 
                                        error_message="Critical data quality checks failed")
            raise Exception("Critical data quality checks failed")
        
        logger.info(f"All data quality checks passed for run {run_id}")
        return success
        
    except Exception as e:
        run_manager.update_run_status(run_id, 'FAILED', error_message=str(e))
        raise


def transform_to_curated(config: Dict[str, Any], **context):
    """Transform raw data to curated format"""
    from etl_framework.spark.spark_processor import SparkDataProcessor
    from etl_framework.core.database_manager import DatabaseManager
    from etl_framework.core.run_manager import RunManager
    
    # Get run context
    run_id = context['ti'].xcom_pull(task_ids='process_csv_file', key='run_id')
    
    # Initialize components
    spark_processor = SparkDataProcessor("ETL_Curated_Transform")
    db_manager = DatabaseManager(
        connection_id=config['target']['connection_id'],
        database_type=config['target']['database']
    )
    run_manager = RunManager(db_manager)
    
    try:
        # Read from raw table
        raw_table = config['tables']['raw']['name']
        raw_df = spark_processor.spark.read \
            .format("jdbc") \
            .option("url", "jdbc:mysql://host:3306/db") \
            .option("dbtable", raw_table) \
            .option("user", "user") \
            .option("password", "password") \
            .load()
        
        # Filter current batch
        raw_df = raw_df.filter(col("etl_batch_id") == run_id)
        
        # Transform to curated
        cur_df = spark_processor.transform_to_curated(raw_df, config)
        
        # Write to curated table
        cur_table = config['tables']['cur']['name']
        connection_config = {
            'database': config['target']['database'],
            'host': 'db_host',
            'port': 3306,
            'database_name': config['target'].get('schema', 'default'),
            'username': 'user',
            'password': 'pass'
        }
        
        row_count = spark_processor.write_to_database(cur_df, cur_table, connection_config)
        
        # Update run status
        run_manager.update_run_status(run_id, 'CUR_LOADED', cur_row_count=row_count)
        
        # Log lineage
        run_manager.log_lineage(
            run_id=run_id,
            source_name=raw_table,
            target_name=cur_table,
            transformation_type='TRANSFORM',
            row_count=row_count
        )
        
        return row_count
        
    except Exception as e:
        run_manager.update_run_status(run_id, 'FAILED', error_message=str(e))
        raise
    finally:
        spark_processor.cleanup()


def load_gold_data(config: Dict[str, Any], **context):
    """Load aggregated data to gold layer"""
    from etl_framework.spark.spark_processor import SparkDataProcessor
    from etl_framework.core.database_manager import DatabaseManager
    from etl_framework.core.run_manager import RunManager
    
    # Get run context
    run_id = context['ti'].xcom_pull(task_ids='process_csv_file', key='run_id')
    
    # Initialize components
    spark_processor = SparkDataProcessor("ETL_Gold_Aggregation")
    db_manager = DatabaseManager(
        connection_id=config['target']['connection_id'],
        database_type=config['target']['database']
    )
    run_manager = RunManager(db_manager)
    
    try:
        # Read from curated table
        cur_table = config['tables']['cur']['name']
        cur_df = spark_processor.spark.read \
            .format("jdbc") \
            .option("url", "jdbc:mysql://host:3306/db") \
            .option("dbtable", cur_table) \
            .option("user", "user") \
            .option("password", "password") \
            .load()
        
        # Create aggregations
        aggregations = config.get('aggregations', [])
        gold_df = spark_processor.create_aggregations(cur_df, aggregations)
        
        # Write to gold table
        gold_table = config['tables']['gold']['name']
        connection_config = {
            'database': config['target']['database'],
            'host': 'db_host',
            'port': 3306,
            'database_name': config['target'].get('schema', 'default'),
            'username': 'user',
            'password': 'pass'
        }
        
        row_count = spark_processor.write_to_database(gold_df, gold_table, connection_config, mode="overwrite")
        
        # Update run status
        run_manager.update_run_status(run_id, 'SUCCESS', 
                                    gold_row_count=row_count,
                                    end_time=datetime.now())
        
        # Log lineage
        run_manager.log_lineage(
            run_id=run_id,
            source_name=cur_table,
            target_name=gold_table,
            transformation_type='AGGREGATE',
            row_count=row_count
        )
        
        return row_count
        
    except Exception as e:
        run_manager.update_run_status(run_id, 'FAILED', error_message=str(e))
        raise
    finally:
        spark_processor.cleanup()
