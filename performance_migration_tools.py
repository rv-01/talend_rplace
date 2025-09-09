# ==========================================
# Performance Optimization & Migration Tools
# ==========================================

# File: tools/performance_optimizer.py
"""
Performance optimization tools for ETL pipelines
"""
import pandas as pd
import numpy as np
from typing import Dict, List, Any, Tuple
import logging
import time
import psutil
import os
from datetime import datetime, timedelta
import json

logger = logging.getLogger(__name__)

class PerformanceOptimizer:
    """Analyze and optimize ETL pipeline performance"""
    
    def __init__(self, db_manager):
        self.db = db_manager
        self.performance_metrics = {}
    
    def analyze_pipeline_performance(self, dataset_id: str, days: int = 30) -> Dict[str, Any]:
        """Comprehensive performance analysis for a pipeline"""
        analysis = {
            'dataset_id': dataset_id,
            'analysis_date': datetime.now().isoformat(),
            'period_days': days,
            'recommendations': []
        }
        
        try:
            # Get historical performance data
            perf_data = self._get_performance_data(dataset_id, days)
            
            if not perf_data:
                logger.warning(f"No performance data found for {dataset_id}")
                return analysis
            
            # Analyze execution times
            analysis['execution_analysis'] = self._analyze_execution_times(perf_data)
            
            # Analyze data volumes
            analysis['volume_analysis'] = self._analyze_data_volumes(perf_data)
            
            # Analyze resource usage patterns
            analysis['resource_analysis'] = self._analyze_resource_patterns(dataset_id)
            
            # Analyze failure patterns
            analysis['failure_analysis'] = self._analyze_failure_patterns(perf_data)
            
            # Generate optimization recommendations
            analysis['recommendations'] = self._generate_recommendations(analysis)
            
            # Store analysis results
            self._store_analysis(analysis)
            
            logger.info(f"Performance analysis completed for {dataset_id}")
            return analysis
            
        except Exception as e:
            logger.error(f"Performance analysis failed: {str(e)}")
            return analysis
    
    def _get_performance_data(self, dataset_id: str, days: int) -> List[Dict]:
        """Get historical performance data"""
        query = """
        SELECT run_id, run_date, status, start_time, end_time,
               TIMESTAMPDIFF(SECOND, start_time, end_time) as duration_seconds,
               raw_row_count, cur_row_count, gold_row_count, source_file_size
        FROM etl_ctrl.run_ledger 
        WHERE dataset_name = %(dataset_id)s
        AND run_date >= DATE_SUB(CURRENT_DATE, INTERVAL %(days)s DAY)
        AND status IN ('SUCCESS', 'FAILED')
        ORDER BY run_date DESC
        """
        
        return self.db.execute_query(query, {'dataset_id': dataset_id, 'days': days})
    
    def _analyze_execution_times(self, perf_data: List[Dict]) -> Dict[str, Any]:
        """Analyze execution time patterns"""
        successful_runs = [r for r in perf_data if r['status'] == 'SUCCESS' and r['duration_seconds']]
        
        if not successful_runs:
            return {'status': 'insufficient_data'}
        
        durations = [r['duration_seconds'] for r in successful_runs]
        
        analysis = {
            'total_runs': len(successful_runs),
            'avg_duration_seconds': np.mean(durations),
            'median_duration_seconds': np.median(durations),
            'min_duration_seconds': np.min(durations),
            'max_duration_seconds': np.max(durations),
            'std_duration_seconds': np.std(durations),
            'percentiles': {
                'p90': np.percentile(durations, 90),
                'p95': np.percentile(durations, 95),
                'p99': np.percentile(durations, 99)
            }
        }
        
        # Identify performance degradation trends
        recent_runs = successful_runs[:10]  # Last 10 runs
        older_runs = successful_runs[-10:] if len(successful_runs) > 10 else []
        
        if older_runs:
            recent_avg = np.mean([r['duration_seconds'] for r in recent_runs])
            older_avg = np.mean([r['duration_seconds'] for r in older_runs])
            degradation_pct = ((recent_avg - older_avg) / older_avg) * 100
            
            analysis['trend_analysis'] = {
                'recent_avg_seconds': recent_avg,
                'historical_avg_seconds': older_avg,
                'degradation_percentage': degradation_pct,
                'is_degrading': degradation_pct > 10  # More than 10% slower
            }
        
        return analysis
    
    def _analyze_data_volumes(self, perf_data: List[Dict]) -> Dict[str, Any]:
        """Analyze data volume patterns and efficiency"""
        successful_runs = [r for r in perf_data if r['status'] == 'SUCCESS' and r['raw_row_count']]
        
        if not successful_runs:
            return {'status': 'insufficient_data'}
        
        # Calculate throughput metrics
        throughputs = []
        for run in successful_runs:
            if run['duration_seconds'] and run['raw_row_count']:
                throughput = run['raw_row_count'] / run['duration_seconds']  # rows per second
                throughputs.append(throughput)
        
        analysis = {
            'avg_input_rows': np.mean([r['raw_row_count'] for r in successful_runs]),
            'avg_throughput_rows_per_sec': np.mean(throughputs) if throughputs else 0,
            'min_throughput': np.min(throughputs) if throughputs else 0,
            'max_throughput': np.max(throughputs) if throughputs else 0,
        }
        
        # Analyze data transformation efficiency
        transformation_ratios = []
        for run in successful_runs:
            if run['raw_row_count'] and run['cur_row_count']:
                ratio = run['cur_row_count'] / run['raw_row_count']
                transformation_ratios.append(ratio)
        
        if transformation_ratios:
            analysis['transformation_efficiency'] = {
                'avg_ratio': np.mean(transformation_ratios),
                'data_loss_percentage': (1 - np.mean(transformation_ratios)) * 100
            }
        
        return analysis
    
    def _analyze_resource_patterns(self, dataset_id: str) -> Dict[str, Any]:
        """Analyze resource usage patterns from Spark metrics"""
        # This would integrate with Spark History Server or monitoring systems
        # For now, return mock analysis
        return {
            'cpu_utilization': {
                'avg_percentage': 65.0,
                'peak_percentage': 85.0,
                'recommendation': 'Consider increasing executor cores for CPU-bound operations'
            },
            'memory_utilization': {
                'avg_percentage': 70.0,
                'peak_percentage': 90.0,
                'recommendation': 'Monitor for memory pressure, consider increasing executor memory'
            },
            'io_patterns': {
                'read_throughput_mb_per_sec': 150.0,
                'write_throughput_mb_per_sec': 120.0,
                'recommendation': 'IO performance is within normal ranges'
            }
        }
    
    def _analyze_failure_patterns(self, perf_data: List[Dict]) -> Dict[str, Any]:
        """Analyze failure patterns and reliability"""
        total_runs = len(perf_data)
        failed_runs = [r for r in perf_data if r['status'] == 'FAILED']
        
        analysis = {
            'total_runs': total_runs,
            'failed_runs': len(failed_runs),
            'failure_rate_percentage': (len(failed_runs) / max(total_runs, 1)) * 100,
            'reliability_score': max(0, 100 - (len(failed_runs) / max(total_runs, 1)) * 100)
        }
        
        # Analyze failure timing patterns
        if failed_runs:
            failure_times = [r['start_time'].hour if r['start_time'] else 0 for r in failed_runs]
            analysis['failure_time_patterns'] = {
                'most_common_hour': max(set(failure_times), key=failure_times.count),
                'failure_hours': failure_times
            }
        
        return analysis
    
    def _generate_recommendations(self, analysis: Dict[str, Any]) -> List[Dict[str, str]]:
        """Generate optimization recommendations based on analysis"""
        recommendations = []
        
        # Execution time recommendations
        exec_analysis = analysis.get('execution_analysis', {})
        if exec_analysis.get('trend_analysis', {}).get('is_degrading'):
            recommendations.append({
                'category': 'performance',
                'priority': 'high',
                'title': 'Performance Degradation Detected',
                'description': f"Pipeline execution time has increased by {exec_analysis['trend_analysis']['degradation_percentage']:.1f}%",
                'action': 'Review recent data volume changes and consider resource scaling'
            })
        
        if exec_analysis.get('std_duration_seconds', 0) > exec_analysis.get('avg_duration_seconds', 0) * 0.5:
            recommendations.append({
                'category': 'consistency',
                'priority': 'medium',
                'title': 'High Execution Time Variance',
                'description': 'Pipeline execution times vary significantly between runs',
                'action': 'Investigate data volume fluctuations and optimize for consistent performance'
            })
        
        # Volume analysis recommendations
        volume_analysis = analysis.get('volume_analysis', {})
        if volume_analysis.get('transformation_efficiency', {}).get('data_loss_percentage', 0) > 20:
            recommendations.append({
                'category': 'data_quality',
                'priority': 'medium',
                'title': 'High Data Loss During Transformation',
                'description': f"Losing {volume_analysis['transformation_efficiency']['data_loss_percentage']:.1f}% of data during transformation",
                'action': 'Review data quality rules and transformation logic'
            })
        
        # Failure analysis recommendations
        failure_analysis = analysis.get('failure_analysis', {})
        if failure_analysis.get('failure_rate_percentage', 0) > 5:
            recommendations.append({
                'category': 'reliability',
                'priority': 'high',
                'title': 'High Failure Rate',
                'description': f"Pipeline failure rate is {failure_analysis['failure_rate_percentage']:.1f}%",
                'action': 'Investigate root causes and implement better error handling'
            })
        
        # Resource optimization recommendations
        resource_analysis = analysis.get('resource_analysis', {})
        cpu_util = resource_analysis.get('cpu_utilization', {}).get('avg_percentage', 0)
        memory_util = resource_analysis.get('memory_utilization', {}).get('avg_percentage', 0)
        
        if cpu_util < 40:
            recommendations.append({
                'category': 'resource_optimization',
                'priority': 'low',
                'title': 'Low CPU Utilization',
                'description': f"Average CPU utilization is only {cpu_util}%",
                'action': 'Consider reducing executor cores or increasing parallelism'
            })
        
        if memory_util > 85:
            recommendations.append({
                'category': 'resource_optimization',
                'priority': 'high',
                'title': 'High Memory Utilization',
                'description': f"Memory utilization reaches {memory_util}%",
                'action': 'Increase executor memory or optimize data processing logic'
            })
        
        return recommendations
    
    def _store_analysis(self, analysis: Dict[str, Any]):
        """Store performance analysis results"""
        try:
            insert_sql = """
            INSERT INTO etl_ctrl.performance_analysis 
            (dataset_id, analysis_date, period_days, analysis_data)
            VALUES (%(dataset_id)s, %(analysis_date)s, %(period_days)s, %(analysis_data)s)
            """
            
            params = {
                'dataset_id': analysis['dataset_id'],
                'analysis_date': analysis['analysis_date'],
                'period_days': analysis['period_days'],
                'analysis_data': json.dumps(analysis)
            }
            
            self.db.execute_query(insert_sql, params)
            logger.info(f"Stored performance analysis for {analysis['dataset_id']}")
            
        except Exception as e:
            logger.error(f"Failed to store analysis: {str(e)}")
    
    def generate_optimization_report(self, dataset_ids: List[str] = None) -> str:
        """Generate a comprehensive optimization report"""
        if not dataset_ids:
            # Get all active datasets
            query = "SELECT dataset_id FROM etl_ctrl.dataset_registry WHERE is_active = 1"
            results = self.db.execute_query(query)
            dataset_ids = [r['dataset_id'] for r in results]
        
        report_lines = [
            "ETL FRAMEWORK PERFORMANCE OPTIMIZATION REPORT",
            "=" * 60,
            f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            f"Datasets Analyzed: {len(dataset_ids)}",
            ""
        ]
        
        high_priority_issues = []
        all_recommendations = []
        
        for dataset_id in dataset_ids:
            analysis = self.analyze_pipeline_performance(dataset_id, days=30)
            
            report_lines.extend([
                f"DATASET: {dataset_id}",
                "-" * 40,
            ])
            
            # Executive summary
            exec_analysis = analysis.get('execution_analysis', {})
            failure_analysis = analysis.get('failure_analysis', {})
            
            if exec_analysis.get('avg_duration_seconds'):
                avg_minutes = exec_analysis['avg_duration_seconds'] / 60
                report_lines.append(f"Average Execution Time: {avg_minutes:.1f} minutes")
            
            reliability_score = failure_analysis.get('reliability_score', 0)
            report_lines.append(f"Reliability Score: {reliability_score:.1f}%")
            
            # Recommendations
            recommendations = analysis.get('recommendations', [])
            all_recommendations.extend(recommendations)
            
            high_priority = [r for r in recommendations if r['priority'] == 'high']
            high_priority_issues.extend(high_priority)
            
            if recommendations:
                report_lines.append("\nKey Recommendations:")
                for rec in recommendations[:3]:  # Top 3 recommendations
                    report_lines.append(f"  • {rec['title']}: {rec['action']}")
            
            report_lines.append("")
        
        # Summary section
        report_lines.extend([
            "SUMMARY",
            "=" * 60,
            f"Total High Priority Issues: {len(high_priority_issues)}",
            f"Total Recommendations: {len(all_recommendations)}",
            ""
        ])
        
        if high_priority_issues:
            report_lines.append("TOP PRIORITY ACTIONS:")
            for issue in high_priority_issues[:5]:  # Top 5 high priority issues
                report_lines.append(f"  1. {issue['title']} - {issue['action']}")
        
        return "\n".join(report_lines)


# File: tools/talend_migrator.py
"""
Migration tool for converting Talend jobs to ETL Framework configurations
"""
import xml.etree.ElementTree as ET
import json
import yaml
import re
from pathlib import Path
from typing import Dict, List, Any, Optional
import logging

logger = logging.getLogger(__name__)

class TalendMigrator:
    """Convert Talend jobs to ETL Framework pipeline configurations"""
    
    def __init__(self):
        self.component_mappings = {
            'tFileInputDelimited': self._map_file_input,
            'tMap': self._map_transformation,
            'tMysqlOutput': self._map_mysql_output,
            'tOracleOutput': self._map_oracle_output,
            'tFilterRow': self._map_filter,
            'tUniqRow': self._map_deduplication,
            'tSchemaComplianceCheck': self._map_data_quality,
            'tFlowMeter': self._map_flow_meter
        }
    
    def analyze_talend_job(self, job_file_path: str) -> Dict[str, Any]:
        """Analyze Talend job file and extract components"""
        try:
            tree = ET.parse(job_file_path)
            root = tree.getroot()
            
            analysis = {
                'job_name': self._extract_job_name(root),
                'components': [],
                'connections': [],
                'complexity_score': 0,
                'migration_feasibility': 'unknown'
            }
            
            # Extract components
            for item in root.findall('.//node'):
                component = self._extract_component_info(item)
                if component:
                    analysis['components'].append(component)
            
            # Extract connections
            for connection in root.findall('.//connection'):
                conn_info = self._extract_connection_info(connection)
                if conn_info:
                    analysis['connections'].append(conn_info)
            
            # Calculate complexity and feasibility
            analysis['complexity_score'] = self._calculate_complexity(analysis)
            analysis['migration_feasibility'] = self._assess_feasibility(analysis)
            
            logger.info(f"Analyzed Talend job: {analysis['job_name']}")
            return analysis
            
        except Exception as e:
            logger.error(f"Failed to analyze Talend job: {str(e)}")
            return {'error': str(e)}
    
    def convert_to_etl_config(self, talend_analysis: Dict[str, Any]) -> Dict[str, Any]:
        """Convert Talend job analysis to ETL Framework configuration"""
        if 'error' in talend_analysis:
            raise ValueError(f"Cannot convert invalid Talend analysis: {talend_analysis['error']}")
        
        job_name = talend_analysis['job_name']
        components = talend_analysis['components']
        
        # Initialize ETL configuration
        etl_config = {
            'dataset': {
                'id': self._normalize_name(job_name),
                'domain': 'migrated',
                'name': job_name,
                'description': f'Migrated from Talend job: {job_name}',
                'owner_email': 'data-team@company.com'
            },
            'source': {},
            'target': {},
            'schema': [],
            'business_logic': {},
            'transformations': [],
            'data_quality': [],
            'migration_notes': []
        }
        
        # Process components
        for component in components:
            self._process_component(component, etl_config)
        
        # Set defaults for missing required fields
        self._set_migration_defaults(etl_config)
        
        # Add migration notes
        etl_config['migration_notes'] = self._generate_migration_notes(talend_analysis)
        
        logger.info(f"Converted Talend job {job_name} to ETL configuration")
        return etl_config
    
    def _extract_job_name(self, root: ET.Element) -> str:
        """Extract job name from Talend XML"""
        process_elem = root.find('.//talendfile:ProcessType', namespaces={'talendfile': 'platform:/resource/TalendInternalBridge/default.properties'})
        if process_elem is not None:
            return process_elem.get('name', 'unknown_job')
        
        # Fallback: look for any name attribute
        for elem in root.iter():
            if 'name' in elem.attrib:
                return elem.get('name')
        
        return 'unknown_job'
    
    def _extract_component_info(self, node: ET.Element) -> Optional[Dict[str, Any]]:
        """Extract component information from XML node"""
        component_name = node.get('componentName')
        if not component_name:
            return None
        
        component = {
            'name': node.get('componentName'),
            'unique_name': node.get('uniqueName'),
            'parameters': {},
            'properties': {}
        }
        
        # Extract element parameters
        for elem_param in node.findall('.//elementParameter'):
            param_name = elem_param.get('name')
            param_value = elem_param.get('value')
            if param_name and param_value:
                component['parameters'][param_name] = param_value
        
        return component
    
    def _extract_connection_info(self, connection: ET.Element) -> Optional[Dict[str, Any]]:
        """Extract connection information"""
        return {
            'source': connection.get('source'),
            'target': connection.get('target'),
            'connector_name': connection.get('connectorName'),
            'label': connection.get('label')
        }
    
    def _process_component(self, component: Dict[str, Any], etl_config: Dict[str, Any]):
        """Process individual Talend component and update ETL config"""
        component_name = component['name']
        
        if component_name in self.component_mappings:
            mapper_func = self.component_mappings[component_name]
            mapper_func(component, etl_config)
        else:
            logger.warning(f"No mapping found for component: {component_name}")
            etl_config['migration_notes'].append(f"Unmapped component: {component_name}")
    
    def _map_file_input(self, component: Dict[str, Any], etl_config: Dict[str, Any]):
        """Map tFileInputDelimited to source configuration"""
        params = component['parameters']
        
        filename = params.get('FILENAME', '').strip('"')
        delimiter = params.get('FIELDDELIMITER', ',').strip('"')
        header = params.get('HEADER', '0') == '1'
        
        etl_config['source'] = {
            'type': 'csv',
            'landing_path': str(Path(filename).parent) if filename else '/data/landing',
            'file_pattern': Path(filename).name if filename else '*.csv',
            'delimiter': delimiter,
            'header': header,
            'encoding': params.get('ENCODING', 'UTF-8').strip('"')
        }
        
        # Extract schema if available
        schema = self._extract_schema_from_component(component)
        if schema:
            etl_config['schema'] = schema
    
    def _map_mysql_output(self, component: Dict[str, Any], etl_config: Dict[str, Any]):
        """Map tMysqlOutput to target configuration"""
        params = component['parameters']
        
        etl_config['target'] = {
            'database': 'mysql',
            'connection_id': 'mysql_prod',  # Default, should be configured
            'schema': params.get('DB_SCHEMA', '').strip('"')
        }
        
        table_name = params.get('TABLE', '').strip('"')
        if table_name:
            etl_config['tables'] = {
                'raw': {'name': f'raw_{table_name}'},
                'cur': {'name': f'cur_{table_name}'}
            }
    
    def _map_oracle_output(self, component: Dict[str, Any], etl_config: Dict[str, Any]):
        """Map tOracleOutput to target configuration"""
        params = component['parameters']
        
        etl_config['target'] = {
            'database': 'oracle',
            'connection_id': 'oracle_prod',  # Default, should be configured
            'schema': params.get('DB_SCHEMA', '').strip('"')
        }
    
    def _map_transformation(self, component: Dict[str, Any], etl_config: Dict[str, Any]):
        """Map tMap to transformation configuration"""
        # tMap is complex - this is a simplified mapping
        etl_config['transformations'].append({
            'name': f"transformation_{component['unique_name']}",
            'type': 'custom',
            'description': 'Complex transformation mapped from tMap component',
            'notes': 'Manual review required - tMap logic needs to be reimplemented'
        })
        
        etl_config['migration_notes'].append(
            f"tMap component {component['unique_name']} requires manual conversion"
        )
    
    def _map_filter(self, component: Dict[str, Any], etl_config: Dict[str, Any]):
        """Map tFilterRow to data quality rules"""
        params = component['parameters']
        condition = params.get('CONDITION', '')
        
        if condition:
            etl_config['data_quality'].append({
                'name': f"filter_rule_{component['unique_name']}",
                'type': 'custom',
                'severity': 'warning',
                'config': {
                    'condition': condition.strip('"'),
                    'description': 'Migrated from tFilterRow component'
                }
            })
    
    def _map_deduplication(self, component: Dict[str, Any], etl_config: Dict[str, Any]):
        """Map tUniqRow to business logic"""
        params = component['parameters']
        
        # Extract key columns for deduplication
        key_columns = []
        for i in range(10):  # Assuming max 10 key columns
            key_col = params.get(f'SCHEMA_COLUMN_{i}')
            if key_col:
                key_columns.append(key_col.strip('"'))
        
        if not etl_config['business_logic']:
            etl_config['business_logic'] = {}
        
        etl_config['business_logic'].update({
            'deduplication_strategy': 'last_occurrence',
            'business_keys': key_columns if key_columns else ['id']
        })
    
    def _map_data_quality(self, component: Dict[str, Any], etl_config: Dict[str, Any]):
        """Map tSchemaComplianceCheck to data quality rules"""
        etl_config['data_quality'].append({
            'name': f"schema_compliance_{component['unique_name']}",
            'type': 'schema_validation',
            'severity': 'critical',
            'config': {
                'description': 'Migrated from tSchemaComplianceCheck'
            }
        })
    
    def _map_flow_meter(self, component: Dict[str, Any], etl_config: Dict[str, Any]):
        """Map tFlowMeter to data quality rules"""
        etl_config['data_quality'].append({
            'name': f"row_count_check_{component['unique_name']}",
            'type': 'row_count',
            'severity': 'warning',
            'config': {
                'min_rows': 1,
                'description': 'Migrated from tFlowMeter component'
            }
        })
    
    def _extract_schema_from_component(self, component: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Extract schema definition from component parameters"""
        schema = []
        params = component['parameters']
        
        # Look for schema information in parameters
        for key, value in params.items():
            if 'SCHEMA' in key and 'COLUMN' in key:
                # This is simplified - real Talend schema extraction is more complex
                column_name = value.strip('"')
                if column_name:
                    schema.append({
                        'name': column_name,
                        'type': 'string',  # Default type
                        'nullable': True
                    })
        
        return schema
    
    def _calculate_complexity(self, analysis: Dict[str, Any]) -> int:
        """Calculate migration complexity score (0-100)"""
        components = analysis['components']
        connections = analysis['connections']
        
        complexity = 0
        
        # Base complexity from component count
        complexity += min(len(components) * 5, 50)
        
        # Additional complexity for specific components
        complex_components = ['tMap', 'tJavaRow', 'tJava', 'tRunJob']
        for comp in components:
            if any(complex_comp in comp['name'] for complex_comp in complex_components):
                complexity += 15
        
        # Complexity from connections (job flow complexity)
        complexity += min(len(connections) * 2, 20)
        
        return min(complexity, 100)
    
    def _assess_feasibility(self, analysis: Dict[str, Any]) -> str:
        """Assess migration feasibility"""
        complexity = analysis['complexity_score']
        components = analysis['components']
        
        # Check for blocking components
        blocking_components = ['tRunJob', 'tJavaRow', 'tJava']
        has_blocking = any(
            any(block in comp['name'] for block in blocking_components)
            for comp in components
        )
        
        if has_blocking:
            return 'complex'
        elif complexity < 30:
            return 'easy'
        elif complexity < 60:
            return 'moderate'
        else:
            return 'complex'
    
    def _set_migration_defaults(self, etl_config: Dict[str, Any]):
        """Set default values for required fields"""
        # Source defaults
        if not etl_config.get('source'):
            etl_config['source'] = {
                'type': 'csv',
                'landing_path': '/data/landing',
                'file_pattern': '*.csv',
                'delimiter': ',',
                'header': True
            }
        
        # Target defaults
        if not etl_config.get('target'):
            etl_config['target'] = {
                'database': 'mysql',
                'connection_id': 'mysql_prod',
                'schema': 'default'
            }
        
        # Schema defaults
        if not etl_config.get('schema'):
            etl_config['schema'] = [
                {'name': 'id', 'type': 'integer', 'nullable': False},
                {'name': 'data', 'type': 'string', 'nullable': True}
            ]
        
        # Business logic defaults
        if not etl_config.get('business_logic'):
            etl_config['business_logic'] = {
                'primary_keys': ['id'],
                'business_keys': ['id'],
                'scd_type': 'SCD1'
            }
    
    def _generate_migration_notes(self, talend_analysis: Dict[str, Any]) -> List[str]:
        """Generate migration notes and manual steps"""
        notes = [
            "MIGRATION NOTES:",
            f"Original Talend job: {talend_analysis['job_name']}",
            f"Complexity score: {talend_analysis['complexity_score']}/100",
            f"Migration feasibility: {talend_analysis['migration_feasibility']}",
            "",
            "MANUAL STEPS REQUIRED:",
        ]
        
        # Add component-specific notes
        components = talend_analysis['components']
        
        tmap_components = [c for c in components if 'tMap' in c['name']]
        if tmap_components:
            notes.append(f"• Review {len(tmap_components)} tMap component(s) - complex transformation logic needs manual conversion")
        
        java_components = [c for c in components if 'tJava' in c['name']]
        if java_components:
            notes.append(f"• Convert {len(java_components)} custom Java component(s) to Python/Spark logic")
        
        notes.extend([
            "• Update database connection configurations",
            "• Test and validate data transformations",
            "• Configure appropriate data quality rules",
            "• Set up scheduling in Airflow",
            "• Verify file paths and naming conventions"
        ])
        
        return notes
    
    def _normalize_name(self, name: str) -> str:
        """Normalize name for use as dataset ID"""
        # Convert to lowercase and replace special characters
        normalized = re.sub(r'[^a-zA-Z0-9_]', '_', name.lower())
        # Remove multiple consecutive underscores
        normalized = re.sub(r'_+', '_', normalized)
        # Remove leading/trailing underscores
        return normalized.strip('_')
    
    def generate_migration_report(self, talend_jobs_dir: str, output_dir: str):
        """Generate migration report for all Talend jobs in directory"""
        talend_dir = Path(talend_jobs_dir)
        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        
        job_files = list(talend_dir.glob('**/*.properties')) + list(talend_dir.glob('**/*.item'))
        
        migration_summary = {
            'total_jobs': len(job_files),
            'migration_report': [],
            'easy_migrations': 0,
            'moderate_migrations': 0,
            'complex_migrations': 0,
            'generated_configs': []
        }
        
        for job_file in job_files:
            try:
                analysis = self.analyze_talend_job(str(job_file))
                
                if 'error' not in analysis:
                    # Convert to ETL config
                    etl_config = self.convert_to_etl_config(analysis)
                    
                    # Save ETL configuration
                    config_filename = f"{analysis['job_name']}.yaml"
                    config_path = output_path / config_filename
                    
                    with open(config_path, 'w') as f:
                        yaml.dump(etl_config, f, default_flow_style=False, indent=2)
                    
                    migration_summary['generated_configs'].append(config_filename)
                    
                    # Update summary counts
                    feasibility = analysis['migration_feasibility']
                    if feasibility == 'easy':
                        migration_summary['easy_migrations'] += 1
                    elif feasibility == 'moderate':
                        migration_summary['moderate_migrations'] += 1
                    else:
                        migration_summary['complex_migrations'] += 1
                
                migration_summary['migration_report'].append({
                    'job_file': str(job_file),
                    'job_name': analysis.get('job_name', 'unknown'),
                    'feasibility': analysis.get('migration_feasibility', 'unknown'),
                    'complexity': analysis.get('complexity_score', 0),
                    'error': analysis.get('error')
                })
                
            except Exception as e:
                logger.error(f"Failed to process {job_file}: {str(e)}")
                migration_summary['migration_report'].append({
                    'job_file': str(job_file),
                    'error': str(e)
                })
        
        # Save migration summary
        summary_path = output_path / 'migration_summary.json'
        with open(summary_path, 'w') as f:
            json.dump(migration_summary, f, indent=2)
        
        logger.info(f"Migration report generated: {len(job_files)} jobs analyzed")
        return migration_summary


# File: examples/sample_data_generator.py
"""
Generate sample data for testing ETL pipelines
"""
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import random
import os
from pathlib import Path

class SampleDataGenerator:
    """Generate realistic sample data for ETL testing"""
    
    def __init__(self, output_dir: str = "sample_data"):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
    
    def generate_customer_orders(self, num_records: int = 10000) -> str:
        """Generate sample customer orders data"""
        np.random.seed(42)
        
        # Generate customer IDs
        customer_ids = np.random.randint(1000, 9999, num_records)
        
        # Generate order data
        start_date = datetime(2024, 1, 1)
        end_date = datetime(2024, 12, 31)
        date_range = (end_date - start_date).days
        
        order_dates = [
            start_date + timedelta(days=random.randint(0, date_range))
            for _ in range(num_records)
        ]
        
        # Product categories
        categories = ['Electronics', 'Clothing', 'Books', 'Home & Garden', 'Sports', 'Toys']
        product_categories = np.random.choice(categories, num_records)
        
        # Order amounts (log-normal distribution for realistic pricing)
        order_amounts = np.random.lognormal(mean=4.0, sigma=1.0, size=num_records)
        order_amounts = np.round(order_amounts, 2)
        
        # Payment methods
        payment_methods = ['CC', 'Cash', 'Check', 'Debit']
        payment_method = np.random.choice(payment_methods, num_records, p=[0.6, 0.1, 0.05, 0.25])
        
        # Sales rep IDs (some orders have no sales rep)
        sales_rep_ids = np.random.choice([None] + list(range(100, 200)), num_records, p=[0.3] + [0.7/100]*100)
        
        # Create DataFrame
        data = pd.DataFrame({
            'order_id': [f'ORD{1000000 + i}' for i in range(num_records)],
            'customer_id': customer_ids,
            'order_date': [d.strftime('%Y-%m-%d') for d in order_dates],
            'order_amount': order_amounts,
            'product_category': product_categories,
            'sales_rep_id': sales_rep_ids,
            'payment_method': payment_method
        })
        
        # Introduce some data quality issues for testing
        # Missing values
        data.loc[random.sample(range(num_records), int(num_records * 0.02)), 'sales_rep_id'] = None
        data.loc[random.sample(range(num_records), int(num_records * 0.01)), 'payment_method'] = None
        
        # Duplicates
        duplicate_indices = random.sample(range(num_records), int(num_records * 0.001))
        for idx in duplicate_indices:
            if idx < num_records - 1:
                data.iloc[idx + 1] = data.iloc[idx].copy()
        
        # Outliers
        outlier_indices = random.sample(range(num_records), int(num_records * 0.005))
        for idx in outlier_indices:
            data.loc[idx, 'order_amount'] = random.uniform(10000, 50000)
        
        # Save to CSV
        filename = self.output_dir / f'customer_orders_{datetime.now().strftime("%Y%m%d")}.csv'
        data.to_csv(filename, index=False)
        
        print(f"Generated {num_records} customer order records: {filename}")
        return str(filename)
    
    def generate_sales_performance(self, num_records: int = 5000) -> str:
        """Generate sample sales performance data"""
        np.random.seed(43)
        
        # Generate date range
        start_date = datetime(2024, 1, 1)
        dates = [start_date + timedelta(days=i) for i in range(365)]
        
        # Sales reps
        sales_reps = [f'REP{100 + i}' for i in range(50)]
        
        # Generate records
        records = []
        for date in dates:
            for rep in random.sample(sales_reps, random.randint(5, 15)):  # Not all reps work every day
                record = {
                    'date': date.strftime('%Y-%m-%d'),
                    'sales_rep_id': rep,
                    'calls_made': random.randint(5, 25),
                    'meetings_held': random.randint(0, 5),
                    'deals_closed': random.randint(0, 3),
                    'revenue_generated': round(random.uniform(0, 5000), 2),
                    'region': random.choice(['North', 'South', 'East', 'West']),
                    'team': random.choice(['Team_A', 'Team_B', 'Team_C'])
                }
                records.append(record)
        
        data = pd.DataFrame(records)
        
        # Introduce data quality issues
        # Negative values (data entry errors)
        error_indices = random.sample(range(len(data)), int(len(data) * 0.002))
        for idx in error_indices:
            data.loc[idx, 'revenue_generated'] = -abs(data.loc[idx, 'revenue_generated'])
        
        # Inconsistent region names
        inconsistent_indices = random.sample(range(len(data)), int(len(data) * 0.01))
        for idx in inconsistent_indices:
            data.loc[idx, 'region'] = random.choice(['NORTH', 'south', 'East_Region'])
        
        filename = self.output_dir / f'sales_performance_{datetime.now().strftime("%Y%m%d")}.csv'
        data.to_csv(filename, index=False)
        
        print(f"Generated {len(records)} sales performance records: {filename}")
        return str(filename)
    
    def generate_inventory_data(self, num_products: int = 1000) -> str:
        """Generate sample inventory data"""
        np.random.seed(44)
        
        # Product categories and subcategories
        categories = {
            'Electronics': ['Phones', 'Laptops', 'Tablets', 'Accessories'],
            'Clothing': ['Shirts', 'Pants', 'Shoes', 'Accessories'],
            'Books': ['Fiction', 'Non-fiction', 'Technical', 'Children'],
            'Home & Garden': ['Furniture', 'Appliances', 'Decor', 'Tools']
        }
        
        records = []
        for i in range(num_products):
            category = random.choice(list(categories.keys()))
            subcategory = random.choice(categories[category])
            
            record = {
                'product_id': f'PROD{10000 + i}',
                'product_name': f'{subcategory} Product {i}',
                'category': category,
                'subcategory': subcategory,
                'unit_price': round(random.uniform(10, 500), 2),
                'quantity_on_hand': random.randint(0, 1000),
                'reorder_level': random.randint(10, 100),
                'supplier': f'Supplier_{random.randint(1, 20)}',
                'last_updated': (datetime.now() - timedelta(days=random.randint(0, 30))).strftime('%Y-%m-%d'),
                'warehouse_location': f'WH{random.randint(1, 5)}-{random.choice(["A", "B", "C"])}{random.randint(1, 99):02d}'
            }
            records.append(record)
        
        data = pd.DataFrame(records)
        
        # Data quality issues
        # Price anomalies
        anomaly_indices = random.sample(range(len(data)), int(len(data) * 0.005))
        for idx in anomaly_indices:
            data.loc[idx, 'unit_price'] = 0.01  # Suspiciously low price
        
        # Missing supplier info
        missing_indices = random.sample(range(len(data)), int(len(data) * 0.02))
        for idx in missing_indices:
            data.loc[idx, 'supplier'] = None
        
        filename = self.output_dir / f'inventory_{datetime.now().strftime("%Y%m%d")}.csv'
        data.to_csv(filename, index=False)
        
        print(f"Generated {len(records)} inventory records: {filename}")
        return str(filename)
    
    def generate_all_samples(self):
        """Generate all sample datasets"""
        print("Generating sample datasets...")
        print("=" * 50)
        
        self.generate_customer_orders(10000)
        self.generate_sales_performance(5000)
        self.generate_inventory_data(1000)
        
        print("=" * 50)
        print(f"All sample data generated in: {self.output_dir}")
        print("\nFiles created:")
        for file in self.output_dir.glob("*.csv"):
            size_mb = file.stat().st_size / (1024 * 1024)
            print(f"  - {file.name} ({size_mb:.2f} MB)")


if __name__ == "__main__":
    generator = SampleDataGenerator()
    generator.generate_all_samples()
