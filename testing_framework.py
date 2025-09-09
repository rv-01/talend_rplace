# ==========================================
# Testing Framework & Quality Assurance
# ==========================================

# File: tests/conftest.py
"""
Pytest configuration and fixtures for ETL framework testing
"""
import pytest
import tempfile
import shutil
from pathlib import Path
import pandas as pd
from unittest.mock import Mock, MagicMock
import yaml
import sys
import os

# Add framework to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'etl_framework'))

from etl_framework.core.database_manager import DatabaseManager
from etl_framework.config.schema_validator import ConfigValidator

@pytest.fixture(scope="session")
def temp_dir():
    """Create temporary directory for test files"""
    temp_path = tempfile.mkdtemp()
    yield Path(temp_path)
    shutil.rmtree(temp_path)

@pytest.fixture
def sample_config():
    """Sample configuration for testing"""
    return {
        "dataset": {
            "id": "test_dataset",
            "domain": "test",
            "name": "test_data",
            "description": "Test dataset for unit testing",
            "owner_email": "test@company.com"
        },
        "source": {
            "type": "csv",
            "landing_path": "/test/landing",
            "file_pattern": "test_*.csv",
            "delimiter": ",",
            "header": True,
            "encoding": "utf-8"
        },
        "target": {
            "database": "mysql",
            "connection_id": "test_mysql",
            "schema": "test_db"
        },
        "schema": [
            {"name": "id", "type": "integer", "nullable": False},
            {"name": "name", "type": "string", "nullable": False},
            {"name": "amount", "type": "decimal", "precision": 10, "scale": 2, "nullable": True},
            {"name": "date", "type": "date", "nullable": True, "format": "yyyy-MM-dd"}
        ],
        "business_logic": {
            "primary_keys": ["id"],
            "business_keys": ["id"],
            "scd_type": "SCD1",
            "deduplication_strategy": "last_occurrence"
        },
        "data_quality": [
            {
                "name": "row_count_check",
                "type": "row_count",
                "severity": "critical",
                "config": {"min_rows": 1, "max_variance_percent": 50}
            },
            {
                "name": "id_not_null",
                "type": "non_null",
                "column": "id",
                "severity": "critical"
            }
        ]
    }

@pytest.fixture
def sample_csv_data():
    """Sample CSV data for testing"""
    return pd.DataFrame({
        'id': [1, 2, 3, 4, 5],
        'name': ['Alice', 'Bob', 'Charlie', 'David', 'Eve'],
        'amount': [100.50, 200.75, 150.25, 300.00, 175.80],
        'date': ['2024-01-01', '2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05']
    })

@pytest.fixture
def mock_database_manager():
    """Mock database manager for testing"""
    mock_db = Mock(spec=DatabaseManager)
    mock_db.execute_query.return_value = [{'cnt': 100}]
    mock_db.get_row_count.return_value = 100
    mock_db.table_exists.return_value = True
    return mock_db

@pytest.fixture
def mock_spark_session():
    """Mock Spark session for testing"""
    from unittest.mock import MagicMock
    
    mock_spark = MagicMock()
    mock_df = MagicMock()
    mock_df.count.return_value = 100
    mock_df.collect.return_value = []
    mock_spark.read.csv.return_value = mock_df
    mock_spark.read.format.return_value.option.return_value.load.return_value = mock_df
    
    return mock_spark


# File: tests/unit/test_config_validator.py
"""
Unit tests for configuration validation
"""
import pytest
import tempfile
import yaml
from etl_framework.config.schema_validator import ConfigValidator

class TestConfigValidator:
    """Test configuration validation functionality"""
    
    def test_valid_config_loading(self, sample_config, temp_dir):
        """Test loading valid configuration"""
        config_file = temp_dir / "test_config.yaml"
        with open(config_file, 'w') as f:
            yaml.dump(sample_config, f)
        
        loaded_config = ConfigValidator.load_config(str(config_file))
        
        assert loaded_config['dataset']['id'] == 'test_dataset'
        assert loaded_config['source']['type'] == 'csv'
        assert 'tables' in loaded_config  # Should be added by defaults
    
    def test_invalid_config_validation(self, temp_dir):
        """Test validation of invalid configuration"""
        invalid_config = {
            "dataset": {
                "id": "test",
                # Missing required fields
            }
        }
        
        config_file = temp_dir / "invalid_config.yaml"
        with open(config_file, 'w') as f:
            yaml.dump(invalid_config, f)
        
        with pytest.raises(Exception):  # Should raise validation error
            ConfigValidator.load_config(str(config_file))
    
    def test_default_application(self, sample_config, temp_dir):
        """Test that defaults are properly applied"""
        # Remove optional fields to test defaults
        del sample_config['business_logic']['deduplication_strategy']
        
        config_file = temp_dir / "test_config.yaml"
        with open(config_file, 'w') as f:
            yaml.dump(sample_config, f)
        
        loaded_config = ConfigValidator.load_config(str(config_file))
        
        # Check that table names are generated
        assert loaded_config['tables']['raw']['name'] == 'raw_test_dataset'
        assert loaded_config['tables']['cur']['name'] == 'cur_test_dataset'
        
        # Check schedule defaults
        assert 'schedule' in loaded_config
        assert loaded_config['schedule']['cron'] == '0 6 * * *'
    
    def test_email_validation(self, sample_config, temp_dir):
        """Test email format validation"""
        sample_config['dataset']['owner_email'] = 'invalid-email'
        
        config_file = temp_dir / "test_config.yaml"
        with open(config_file, 'w') as f:
            yaml.dump(sample_config, f)
        
        with pytest.raises(Exception):
            ConfigValidator.load_config(str(config_file))


# File: tests/unit/test_database_manager.py
"""
Unit tests for database management
"""
import pytest
from unittest.mock import Mock, patch, MagicMock
import pandas as pd
from etl_framework.core.database_manager import DatabaseManager

class TestDatabaseManager:
    """Test database management functionality"""
    
    @patch('etl_framework.core.database_manager.BaseHook')
    @patch('etl_framework.core.database_manager.sa.create_engine')
    def test_mysql_connection(self, mock_create_engine, mock_base_hook):
        """Test MySQL connection setup"""
        # Mock Airflow connection
        mock_conn = Mock()
        mock_conn.login = 'user'
        mock_conn.password = 'pass'
        mock_conn.host = 'localhost'
        mock_conn.port = 3306
        mock_conn.schema = 'test_db'
        mock_base_hook.get_connection.return_value = mock_conn
        
        # Mock engine
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine
        
        db_manager = DatabaseManager('test_mysql', 'mysql')
        
        # Access engine property to trigger connection
        engine = db_manager.engine
        
        mock_create_engine.assert_called_once()
        connection_string = mock_create_engine.call_args[0][0]
        assert 'mysql+pymysql' in connection_string
        assert 'user:pass@localhost:3306/test_db' in connection_string
    
    @patch('etl_framework.core.database_manager.BaseHook')
    @patch('etl_framework.core.database_manager.sa.create_engine')
    def test_oracle_connection(self, mock_create_engine, mock_base_hook):
        """Test Oracle connection setup"""
        mock_conn = Mock()
        mock_conn.login = 'user'
        mock_conn.password = 'pass'
        mock_conn.host = 'localhost'
        mock_conn.port = 1521
        mock_conn.schema = 'test_db'
        mock_base_hook.get_connection.return_value = mock_conn
        
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine
        
        db_manager = DatabaseManager('test_oracle', 'oracle')
        engine = db_manager.engine
        
        connection_string = mock_create_engine.call_args[0][0]
        assert 'oracle+cx_oracle' in connection_string
    
    def test_unsupported_database_type(self):
        """Test handling of unsupported database types"""
        with pytest.raises(ValueError, match="Unsupported database type"):
            db_manager = DatabaseManager('test_conn', 'unsupported')
            _ = db_manager.engine
    
    @patch('etl_framework.core.database_manager.BaseHook')
    @patch('etl_framework.core.database_manager.sa.create_engine')
    def test_execute_query(self, mock_create_engine, mock_base_hook):
        """Test query execution"""
        # Setup mocks
        mock_conn = Mock()
        mock_base_hook.get_connection.return_value = mock_conn
        
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine
        
        mock_connection = Mock()
        mock_engine.connect.return_value.__enter__.return_value = mock_connection
        
        mock_result = Mock()
        mock_result.__iter__.return_value = [{'id': 1, 'name': 'test'}]
        mock_connection.execute.return_value = mock_result
        
        db_manager = DatabaseManager('test_conn', 'mysql')
        result = db_manager.execute_query("SELECT * FROM test")
        
        assert len(result) == 1
        assert result[0]['id'] == 1
    
    @patch('etl_framework.core.database_manager.BaseHook')
    @patch('etl_framework.core.database_manager.sa.create_engine')
    def test_insert_dataframe(self, mock_create_engine, mock_base_hook):
        """Test DataFrame insertion"""
        mock_conn = Mock()
        mock_base_hook.get_connection.return_value = mock_conn
        
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine
        
        db_manager = DatabaseManager('test_conn', 'mysql')
        
        # Mock pandas to_sql method
        test_df = pd.DataFrame({'id': [1, 2], 'name': ['a', 'b']})
        
        with patch.object(test_df, 'to_sql') as mock_to_sql:
            db_manager.insert_dataframe(test_df, 'test_table')
            
            mock_to_sql.assert_called_once_with(
                'test_table',
                mock_engine,
                if_exists='append',
                index=False,
                method='multi',
                chunksize=10000
            )


# File: tests/unit/test_data_quality.py
"""
Unit tests for data quality engine
"""
import pytest
from unittest.mock import Mock, patch
from etl_framework.quality.dq_engine import DataQualityEngine

class TestDataQualityEngine:
    """Test data quality validation functionality"""
    
    def test_row_count_check_pass(self, mock_database_manager):
        """Test successful row count validation"""
        mock_database_manager.get_row_count.return_value = 150
        mock_database_manager.execute_query.return_value = [{'avg_count': 140}]
        
        dq_engine = DataQualityEngine(mock_database_manager)
        
        rule = {
            'name': 'row_count_check',
            'type': 'row_count',
            'severity': 'critical',
            'config': {'min_rows': 100, 'max_variance_percent': 20}
        }
        
        result = dq_engine._execute_single_rule('test_run', 'test_dataset', rule, 'test_table')
        
        assert result['status'] == 'PASSED'
        assert result['rule_name'] == 'row_count_check'
    
    def test_row_count_check_fail_minimum(self, mock_database_manager):
        """Test row count validation failure due to minimum threshold"""
        mock_database_manager.get_row_count.return_value = 50  # Below minimum
        
        dq_engine = DataQualityEngine(mock_database_manager)
        
        rule = {
            'name': 'row_count_check',
            'type': 'row_count',
            'severity': 'critical',
            'config': {'min_rows': 100, 'max_variance_percent': 20}
        }
        
        result = dq_engine._execute_single_rule('test_run', 'test_dataset', rule, 'test_table')
        
        assert result['status'] == 'FAILED'
        assert 'below minimum' in result['error_details']
    
    def test_non_null_check_pass(self, mock_database_manager):
        """Test successful non-null validation"""
        mock_database_manager.execute_query.return_value = [{'null_count': 0}]
        
        dq_engine = DataQualityEngine(mock_database_manager)
        
        rule = {
            'name': 'non_null_check',
            'type': 'non_null',
            'column': 'id',
            'severity': 'critical'
        }
        
        result = dq_engine._execute_single_rule('test_run', 'test_dataset', rule, 'test_table')
        
        assert result['status'] == 'PASSED'
    
    def test_non_null_check_fail(self, mock_database_manager):
        """Test non-null validation failure"""
        mock_database_manager.execute_query.return_value = [{'null_count': 5}]
        
        dq_engine = DataQualityEngine(mock_database_manager)
        
        rule = {
            'name': 'non_null_check',
            'type': 'non_null',
            'column': 'id',
            'severity': 'critical'
        }
        
        result = dq_engine._execute_single_rule('test_run', 'test_dataset', rule, 'test_table')
        
        assert result['status'] == 'FAILED'
        assert '5 nulls' in result['actual_value']
    
    def test_range_check_pass(self, mock_database_manager):
        """Test successful range validation"""
        mock_database_manager.execute_query.return_value = [{'violation_count': 0}]
        
        dq_engine = DataQualityEngine(mock_database_manager)
        
        rule = {
            'name': 'range_check',
            'type': 'range',
            'column': 'amount',
            'severity': 'warning',
            'config': {'min_value': 0, 'max_value': 1000}
        }
        
        result = dq_engine._execute_single_rule('test_run', 'test_dataset', rule, 'test_table')
        
        assert result['status'] == 'PASSED'
    
    def test_uniqueness_check_fail(self, mock_database_manager):
        """Test uniqueness validation failure"""
        mock_database_manager.execute_query.return_value = [{'duplicate_count': 3}]
        
        dq_engine = DataQualityEngine(mock_database_manager)
        
        rule = {
            'name': 'uniqueness_check',
            'type': 'uniqueness',
            'column': 'id',
            'severity': 'critical'
        }
        
        result = dq_engine._execute_single_rule('test_run', 'test_dataset', rule, 'test_table')
        
        assert result['status'] == 'FAILED'
        assert '3 duplicate values' in result['actual_value']
    
    def test_execute_dq_checks_with_critical_failure(self, mock_database_manager):
        """Test DQ checks execution with critical failures"""
        # Mock different results for different rules
        def mock_execute_single_rule(run_id, dataset_id, rule, table_name):
            if rule['name'] == 'critical_rule':
                return {
                    'run_id': run_id,
                    'rule_name': rule['name'],
                    'dataset_id': dataset_id,
                    'status': 'FAILED',
                    'severity': 'critical',
                    'error_details': 'Critical failure'
                }
            else:
                return {
                    'run_id': run_id,
                    'rule_name': rule['name'],
                    'dataset_id': dataset_id,
                    'status': 'PASSED',
                    'severity': 'warning'
                }
        
        dq_engine = DataQualityEngine(mock_database_manager)
        
        with patch.object(dq_engine, '_execute_single_rule', side_effect=mock_execute_single_rule):
            with patch.object(dq_engine, '_store_dq_results'):
                rules = [
                    {'name': 'critical_rule', 'severity': 'critical'},
                    {'name': 'warning_rule', 'severity': 'warning'}
                ]
                
                success, results = dq_engine.execute_dq_checks('test_run', 'test_dataset', rules, 'test_table')
                
                assert not success  # Should fail due to critical failure
                assert len(results) == 2


# File: tests/integration/test_end_to_end.py
"""
Integration tests for complete ETL pipeline
"""
import pytest
import tempfile
import pandas as pd
from pathlib import Path
import yaml
from unittest.mock import patch, Mock

class TestEndToEndPipeline:
    """Test complete ETL pipeline execution"""
    
    @pytest.fixture
    def test_environment(self, temp_dir, sample_config, sample_csv_data):
        """Set up test environment with files and configuration"""
        # Create directory structure
        landing_dir = temp_dir / "landing"
        archive_dir = temp_dir / "archive"
        config_dir = temp_dir / "config"
        
        landing_dir.mkdir()
        archive_dir.mkdir()
        config_dir.mkdir()
        
        # Update config paths
        sample_config['source']['landing_path'] = str(landing_dir)
        sample_config['source']['archive_path'] = str(archive_dir)
        
        # Create test CSV file
        csv_file = landing_dir / "test_data_20240101.csv"
        sample_csv_data.to_csv(csv_file, index=False)
        
        # Create config file
        config_file = config_dir / "test_config.yaml"
        with open(config_file, 'w') as f:
            yaml.dump(sample_config, f)
        
        return {
            'landing_dir': landing_dir,
            'archive_dir': archive_dir,
            'config_file': config_file,
            'csv_file': csv_file,
            'config': sample_config
        }
    
    def test_config_loading_and_validation(self, test_environment):
        """Test configuration loading in realistic scenario"""
        from etl_framework.config.schema_validator import ConfigValidator
        
        loaded_config = ConfigValidator.load_config(str(test_environment['config_file']))
        
        assert loaded_config['dataset']['id'] == 'test_dataset'
        assert 'tables' in loaded_config
        assert 'schedule' in loaded_config
    
    @patch('etl_framework.core.database_manager.BaseHook')
    @patch('etl_framework.core.database_manager.sa.create_engine')
    def test_database_operations(self, mock_create_engine, mock_base_hook, test_environment):
        """Test database operations with realistic data"""
        from etl_framework.core.database_manager import DatabaseManager
        from etl_framework.core.run_manager import RunManager
        
        # Setup mocks
        mock_conn = Mock()
        mock_conn.login = 'test_user'
        mock_conn.password = 'test_pass'
        mock_conn.host = 'localhost'
        mock_conn.port = 3306
        mock_conn.schema = 'test_db'
        mock_base_hook.get_connection.return_value = mock_conn
        
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine
        
        # Mock database responses
        mock_connection = Mock()
        mock_engine.connect.return_value.__enter__.return_value = mock_connection
        
        db_manager = DatabaseManager('test_mysql', 'mysql')
        run_manager = RunManager(db_manager)
        
        with patch.object(db_manager, 'execute_query') as mock_execute:
            # Test run creation
            run_id = run_manager.start_run('test_dag', 'test_dataset', str(test_environment['csv_file']))
            
            assert run_id.startswith('test_dataset_')
            mock_execute.assert_called()
    
    @patch('etl_framework.spark.spark_processor.SparkSession')
    def test_spark_processing(self, mock_spark_session, test_environment, sample_csv_data):
        """Test Spark data processing operations"""
        from etl_framework.spark.spark_processor import SparkDataProcessor
        
        # Mock Spark session and DataFrame
        mock_spark = Mock()
        mock_spark_session.builder.appName.return_value.config.return_value.config.return_value.getOrCreate.return_value = mock_spark
        
        mock_df = Mock()
        mock_df.count.return_value = len(sample_csv_data)
        mock_df.withColumn.return_value = mock_df
        mock_spark.read.option.return_value.option.return_value.option.return_value.option.return_value.option.return_value.schema.return_value.csv.return_value = mock_df
        
        processor = SparkDataProcessor()
        
        # Test CSV reading
        result_df = processor.read_csv(
            str(test_environment['csv_file']),
            test_environment['config']['schema'],
            test_environment['config']['source']
        )
        
        assert result_df is not None
        mock_spark.read.option.assert_called()
    
    def test_data_quality_integration(self, test_environment, mock_database_manager):
        """Test data quality checks in integrated scenario"""
        from etl_framework.quality.dq_engine import DataQualityEngine
        
        # Mock successful DQ results
        mock_database_manager.execute_query.side_effect = [
            [{'null_count': 0}],  # Non-null check
            [{'avg_count': 100}],  # Row count historical average
        ]
        mock_database_manager.get_row_count.return_value = 105
        
        dq_engine = DataQualityEngine(mock_database_manager)
        
        dq_rules = test_environment['config']['data_quality']
        success, results = dq_engine.execute_dq_checks(
            'test_run_123',
            'test_dataset',
            dq_rules,
            'test_table'
        )
        
        assert success
        assert len(results) == len(dq_rules)
        
        # Verify all rules were executed
        rule_names = [r['rule_name'] for r in results]
        expected_rules = [rule['name'] for rule in dq_rules]
        assert set(rule_names) == set(expected_rules)


# File: tests/performance/test_performance.py
"""
Performance tests for ETL framework
"""
import pytest
import time
import pandas as pd
from unittest.mock import patch, Mock
import numpy as np

class TestPerformance:
    """Performance benchmarking tests"""
    
    @pytest.fixture
    def large_dataset(self):
        """Generate large dataset for performance testing"""
        np.random.seed(42)
        size = 100000  # 100K rows
        
        return pd.DataFrame({
            'id': range(size),
            'name': [f'name_{i}' for i in range(size)],
            'amount': np.random.uniform(10, 1000, size),
            'category': np.random.choice(['A', 'B', 'C', 'D'], size),
            'date': pd.date_range('2024-01-01', periods=size, freq='1min')
        })
    
    def test_config_validation_performance(self, sample_config, temp_dir):
        """Test configuration validation performance"""
        from etl_framework.config.schema_validator import ConfigValidator
        
        # Create large schema configuration
        large_schema = []
        for i in range(100):  # 100 columns
            large_schema.append({
                'name': f'column_{i}',
                'type': 'string',
                'nullable': True
            })
        
        sample_config['schema'] = large_schema
        
        config_file = temp_dir / "large_config.yaml"
        import yaml
        with open(config_file, 'w') as f:
            yaml.dump(sample_config, f)
        
        start_time = time.time()
        loaded_config = ConfigValidator.load_config(str(config_file))
        validation_time = time.time() - start_time
        
        # Should validate in under 1 second
        assert validation_time < 1.0
        assert len(loaded_config['schema']) == 100
    
    @patch('etl_framework.core.database_manager.BaseHook')
    @patch('etl_framework.core.database_manager.sa.create_engine')
    def test_database_bulk_operations_performance(self, mock_create_engine, mock_base_hook, large_dataset):
        """Test database bulk operations performance"""
        from etl_framework.core.database_manager import DatabaseManager
        
        # Setup mocks
        mock_conn = Mock()
        mock_base_hook.get_connection.return_value = mock_conn
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine
        
        db_manager = DatabaseManager('test_conn', 'mysql')
        
        # Mock pandas to_sql to measure call time
        with patch.object(large_dataset, 'to_sql') as mock_to_sql:
            start_time = time.time()
            db_manager.insert_dataframe(large_dataset, 'test_table')
            operation_time = time.time() - start_time
            
            # Should call to_sql with optimal parameters
            mock_to_sql.assert_called_once()
            call_kwargs = mock_to_sql.call_args[1]
            assert call_kwargs['chunksize'] == 10000
            assert call_kwargs['method'] == 'multi'
            
            # Operation should complete quickly (mocked)
            assert operation_time < 0.1
    
    def test_data_quality_performance(self, mock_database_manager):
        """Test data quality checks performance with multiple rules"""
        from etl_framework.quality.dq_engine import DataQualityEngine
        
        # Mock database responses for fast execution
        mock_database_manager.execute_query.return_value = [{'count': 0}]
        mock_database_manager.get_row_count.return_value = 100000
        
        dq_engine = DataQualityEngine(mock_database_manager)
        
        # Create many DQ rules
        many_rules = []
        for i in range(50):  # 50 rules
            many_rules.append({
                'name': f'rule_{i}',
                'type': 'non_null',
                'column': f'column_{i}',
                'severity': 'warning'
            })
        
        start_time = time.time()
        success, results = dq_engine.execute_dq_checks(
            'test_run',
            'test_dataset',
            many_rules,
            'test_table'
        )
        execution_time = time.time() - start_time
        
        # Should handle 50 rules in under 5 seconds
        assert execution_time < 5.0
        assert len(results) == 50
        assert success  # All mocked to pass
    
    @pytest.mark.slow
    def test_memory_usage_large_dataset(self, large_dataset):
        """Test memory usage with large datasets"""
        import psutil
        import os
        
        process = psutil.Process(os.getpid())
        initial_memory = process.memory_info().rss / 1024 / 1024  # MB
        
        # Simulate processing operations
        result = large_dataset.copy()
        result['new_column'] = result['amount'] * 2
        result = result.groupby('category').agg({'amount': 'sum'}).reset_index()
        
        final_memory = process.memory_info().rss / 1024 / 1024  # MB
        memory_increase = final_memory - initial_memory
        
        # Memory increase should be reasonable (less than 500MB for test data)
        assert memory_increase < 500
        
        # Clean up
        del result, large_dataset


# File: tests/test_runner.py
"""
Test runner script for ETL framework
"""
import pytest
import sys
import os
from pathlib import Path

def run_all_tests():
    """Run all tests with coverage reporting"""
    test_dir = Path(__file__).parent
    project_root = test_dir.parent
    
    # Add project root to Python path
    sys.path.insert(0, str(project_root))
    
    # Test arguments
    args = [
        str(test_dir),
        '-v',  # Verbose output
        '--tb=short',  # Short traceback format
        '--strict-markers',  # Strict marker handling
        '--cov=etl_framework',  # Coverage for etl_framework module
        '--cov-report=html',  # HTML coverage report
        '--cov-report=term-missing',  # Terminal coverage with missing lines
        '--cov-fail-under=80',  # Fail if coverage under 80%
        '-x',  # Stop on first failure
    ]
    
    # Run pytest
    exit_code = pytest.main(args)
    return exit_code

def run_unit_tests():
    """Run only unit tests"""
    test_dir = Path(__file__).parent
    args = [
        str(test_dir / "unit"),
        '-v',
        '--tb=short'
    ]
    return pytest.main(args)

def run_integration_tests():
    """Run only integration tests"""
    test_dir = Path(__file__).parent
    args = [
        str(test_dir / "integration"),
        '-v',
        '--tb=short'
    ]
    return pytest.main(args)

def run_performance_tests():
    """Run performance tests"""
    test_dir = Path(__file__).parent
    args = [
        str(test_dir / "performance"),
        '-v',
        '--tb=short',
        '-m', 'not slow'  # Skip slow tests by default
    ]
    return pytest.main(args)

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="ETL Framework Test Runner")
    parser.add_argument('--type', choices=['all', 'unit', 'integration', 'performance'], 
                       default='all', help='Type of tests to run')
    parser.add_argument('--slow', action='store_true', help='Include slow tests')
    
    args = parser.parse_args()
    
    if args.type == 'unit':
        exit_code = run_unit_tests()
    elif args.type == 'integration':
        exit_code = run_integration_tests()
    elif args.type == 'performance':
        exit_code = run_performance_tests()
    else:
        exit_code = run_all_tests()
    
    sys.exit(exit_code)


# File: pytest.ini
[tool:pytest]
testpaths = tests
python_files = test_*.py
python_classes = Test*
python_functions = test_*
addopts = 
    --strict-markers
    --disable-warnings
    --tb=short
markers =
    slow: marks tests as slow (deselect with '-m "not slow"')
    integration: marks tests as integration tests
    unit: marks tests as unit tests
    performance: marks tests as performance tests


# File: .github/workflows/test.yml
name: Test ETL Framework

on:
  push:
    branches: [ main, develop ]
  pull_request:
    branches: [ main ]

jobs:
  test:
    runs-on: ubuntu-latest
    strategy:
      matrix:
        python-version: [3.9, 3.10, 3.11]
    
    services:
      mysql:
        image: mysql:8.0
        env:
          MYSQL_ROOT_PASSWORD: root
          MYSQL_DATABASE: test_etl
        ports:
          - 3306:3306
        options: --health-cmd="mysqladmin ping" --health-interval=10s --health-timeout=5s --health-retries=3
    
    steps:
    - uses: actions/checkout@v3
    
    - name: Set up Python ${{ matrix.python-version }}
      uses: actions/setup-python@v3
      with:
        python-version: ${{ matrix.python-version }}
    
    - name: Install dependencies
      run: |
        python -m pip install --upgrade pip
        pip install -r docker/requirements.txt
        pip install pytest pytest-cov pytest-mock
    
    - name: Wait for MySQL
      run: |
        while ! mysqladmin ping -h"127.0.0.1" -P"3306" -u"root" -p"root" --silent; do
          sleep 1
        done
    
    - name: Run unit tests
      run: |
        python tests/test_runner.py --type unit
    
    - name: Run integration tests
      run: |
        python tests/test_runner.py --type integration
      env:
        DATABASE_URL: mysql://root:root@localhost:3306/test_etl
    
    - name: Upload coverage reports
      uses: codecov/codecov-action@v3
      with:
        file: ./coverage.xml
        flags: unittests
        name: codecov-umbrella
