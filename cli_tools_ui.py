# ==========================================
# CLI Tools & Web Management UI
# ==========================================

# File: cli/etl_cli.py
#!/usr/bin/env python3
"""
ETL Framework Command Line Interface
"""
import click
import yaml
import json
import sys
import os
from pathlib import Path
from datetime import datetime, timedelta
import pandas as pd
from tabulate import tabulate

# Add framework to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'etl_framework'))

from etl_framework.config.schema_validator import ConfigValidator
from etl_framework.core.database_manager import DatabaseManager
from etl_framework.core.run_manager import RunManager

@click.group()
@click.option('--env', default='dev', help='Environment (dev/test/prod)')
@click.option('--config-dir', default='configs', help='Configuration directory')
@click.pass_context
def cli(ctx, env, config_dir):
    """ETL Framework CLI - Manage and monitor ETL pipelines"""
    ctx.ensure_object(dict)
    ctx.obj['ENV'] = env
    ctx.obj['CONFIG_DIR'] = config_dir
    click.echo(f"ETL Framework CLI - Environment: {env}")

@cli.group()
def config():
    """Configuration management commands"""
    pass

@config.command()
@click.argument('config_file')
@click.pass_context
def validate(ctx, config_file):
    """Validate a configuration file"""
    try:
        config_path = Path(ctx.obj['CONFIG_DIR']) / config_file
        config = ConfigValidator.load_config(str(config_path))
        click.echo(f"✅ Configuration {config_file} is valid")
        click.echo(f"Dataset: {config['dataset']['id']}")
        click.echo(f"Owner: {config['dataset']['owner_email']}")
        click.echo(f"Schedule: {config.get('schedule', {}).get('cron', 'Not set')}")
    except Exception as e:
        click.echo(f"❌ Configuration validation failed: {str(e)}", err=True)
        sys.exit(1)

@config.command()
@click.argument('domain')
@click.argument('dataset_name')
@click.option('--template', default='basic', help='Template to use (basic/advanced)')
@click.pass_context
def create(ctx, domain, dataset_name, template):
    """Create a new configuration file from template"""
    template_config = {
        'dataset': {
            'id': f"{domain}_{dataset_name}",
            'domain': domain,
            'name': dataset_name,
            'description': f"ETL pipeline for {dataset_name}",
            'owner_email': 'data-team@company.com'
        },
        'source': {
            'type': 'csv',
            'landing_path': f'/data/landing/{domain}/{dataset_name}',
            'file_pattern': f'{dataset_name}_*.csv',
            'delimiter': ',',
            'header': True,
            'encoding': 'utf-8'
        },
        'target': {
            'database': 'mysql',
            'connection_id': f'mysql_{ctx.obj["ENV"]}',
            'schema': f'{domain}_db'
        },
        'schema': [
            {'name': 'id', 'type': 'integer', 'nullable': False},
            {'name': 'name', 'type': 'string', 'nullable': False},
            {'name': 'created_date', 'type': 'date', 'nullable': True}
        ],
        'business_logic': {
            'primary_keys': ['id'],
            'business_keys': ['id'],
            'scd_type': 'SCD1'
        },
        'data_quality': [
            {
                'name': 'row_count_check',
                'type': 'row_count',
                'severity': 'critical',
                'config': {'min_rows': 1}
            }
        ]
    }
    
    config_dir = Path(ctx.obj['CONFIG_DIR']) / 'pipelines' / domain
    config_dir.mkdir(parents=True, exist_ok=True)
    
    config_file = config_dir / f"{dataset_name}.yaml"
    with open(config_file, 'w') as f:
        yaml.dump(template_config, f, default_flow_style=False, indent=2)
    
    click.echo(f"✅ Created configuration file: {config_file}")
    click.echo(f"💡 Edit the file to customize for your specific requirements")

@config.command()
@click.pass_context
def list(ctx):
    """List all configuration files"""
    config_root = Path(ctx.obj['CONFIG_DIR']) / 'pipelines'
    
    if not config_root.exists():
        click.echo("No configuration directory found")
        return
    
    configs = []
    for config_file in config_root.rglob('*.yaml'):
        try:
            config = ConfigValidator.load_config(str(config_file))
            relative_path = config_file.relative_to(config_root)
            configs.append([
                str(relative_path),
                config['dataset']['id'],
                config['dataset']['domain'],
                config['dataset']['owner_email'],
                config.get('schedule', {}).get('cron', 'Not set')
            ])
        except Exception as e:
            configs.append([str(config_file.relative_to(config_root)), 'INVALID', '', '', str(e)])
    
    if configs:
        headers = ['Config File', 'Dataset ID', 'Domain', 'Owner', 'Schedule']
        click.echo(tabulate(configs, headers=headers, tablefmt='grid'))
    else:
        click.echo("No configuration files found")

@cli.group()
def pipeline():
    """Pipeline management commands"""
    pass

@pipeline.command()
@click.option('--days', default=7, help='Number of days to look back')
@click.option('--status', help='Filter by status (SUCCESS/FAILED/RUNNING)')
@click.pass_context
def status(ctx, days, status):
    """Show pipeline execution status"""
    try:
        # Connect to control database
        db_manager = DatabaseManager(f'mysql_{ctx.obj["ENV"]}', 'mysql')
        
        # Query recent runs
        where_clause = f"run_date >= DATE_SUB(CURRENT_DATE, INTERVAL {days} DAY)"
        if status:
            where_clause += f" AND status = '{status}'"
        
        query = f"""
        SELECT dataset_name, run_date, status, 
               TIMESTAMPDIFF(MINUTE, start_time, end_time) as duration_minutes,
               raw_row_count, cur_row_count, error_message
        FROM etl_ctrl.run_ledger 
        WHERE {where_clause}
        ORDER BY run_date DESC, start_time DESC
        LIMIT 50
        """
        
        results = db_manager.execute_query(query)
        
        if results:
            table_data = []
            for row in results:
                table_data.append([
                    row['dataset_name'],
                    row['run_date'],
                    row['status'],
                    row['duration_minutes'] or 'N/A',
                    row['raw_row_count'] or 0,
                    row['cur_row_count'] or 0,
                    (row['error_message'][:50] + '...') if row['error_message'] else ''
                ])
            
            headers = ['Dataset', 'Date', 'Status', 'Duration (min)', 'Raw Rows', 'Cur Rows', 'Error']
            click.echo(tabulate(table_data, headers=headers, tablefmt='grid'))
        else:
            click.echo("No pipeline runs found for the specified criteria")
            
    except Exception as e:
        click.echo(f"❌ Failed to get pipeline status: {str(e)}", err=True)

@pipeline.command()
@click.argument('dataset_name')
@click.option('--limit', default=10, help='Number of runs to show')
@click.pass_context
def logs(ctx, dataset_name, limit):
    """Show logs for a specific dataset"""
    try:
        db_manager = DatabaseManager(f'mysql_{ctx.obj["ENV"]}', 'mysql')
        
        query = """
        SELECT run_id, run_date, status, start_time, end_time, error_message
        FROM etl_ctrl.run_ledger 
        WHERE dataset_name = %(dataset_name)s
        ORDER BY run_date DESC, start_time DESC
        LIMIT %(limit)s
        """
        
        results = db_manager.execute_query(query, {'dataset_name': dataset_name, 'limit': limit})
        
        if results:
            for run in results:
                click.echo(f"\n{'='*80}")
                click.echo(f"Run ID: {run['run_id']}")
                click.echo(f"Date: {run['run_date']} | Status: {run['status']}")
                click.echo(f"Started: {run['start_time']} | Ended: {run['end_time']}")
                if run['error_message']:
                    click.echo(f"Error: {run['error_message']}")
        else:
            click.echo(f"No runs found for dataset: {dataset_name}")
            
    except Exception as e:
        click.echo(f"❌ Failed to get logs: {str(e)}", err=True)

@pipeline.command()
@click.argument('dataset_name')
@click.option('--days', default=30, help='Number of days for DQ analysis')
@click.pass_context
def dq_report(ctx, dataset_name, days):
    """Generate data quality report for a dataset"""
    try:
        db_manager = DatabaseManager(f'mysql_{ctx.obj["ENV"]}', 'mysql')
        
        query = """
        SELECT dr.rule_name, dr.severity, 
               COUNT(*) as total_checks,
               SUM(CASE WHEN dqr.status = 'PASSED' THEN 1 ELSE 0 END) as passed,
               SUM(CASE WHEN dqr.status = 'FAILED' THEN 1 ELSE 0 END) as failed,
               ROUND(SUM(CASE WHEN dqr.status = 'PASSED' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as success_rate
        FROM etl_ctrl.dq_rules dr
        LEFT JOIN etl_ctrl.dq_results dqr ON dr.rule_id = dqr.rule_id
        WHERE dr.dataset_id = %(dataset_name)s
        AND dqr.created_at >= DATE_SUB(CURRENT_TIMESTAMP, INTERVAL %(days)s DAY)
        GROUP BY dr.rule_name, dr.severity
        ORDER BY dr.severity, success_rate
        """
        
        results = db_manager.execute_query(query, {'dataset_name': dataset_name, 'days': days})
        
        if results:
            click.echo(f"\n📊 Data Quality Report for {dataset_name} (Last {days} days)")
            click.echo("="*80)
            
            table_data = [[r['rule_name'], r['severity'], r['total_checks'], 
                          r['passed'], r['failed'], f"{r['success_rate']}%"] for r in results]
            
            headers = ['Rule Name', 'Severity', 'Total Checks', 'Passed', 'Failed', 'Success Rate']
            click.echo(tabulate(table_data, headers=headers, tablefmt='grid'))
            
            # Overall score
            critical_rules = [r for r in results if r['severity'] == 'critical']
            if critical_rules:
                avg_critical_success = sum(r['success_rate'] for r in critical_rules) / len(critical_rules)
                click.echo(f"\n🎯 Critical Rules Average Success Rate: {avg_critical_success:.2f}%")
        else:
            click.echo(f"No data quality results found for dataset: {dataset_name}")
            
    except Exception as e:
        click.echo(f"❌ Failed to generate DQ report: {str(e)}", err=True)

@cli.group()
def monitor():
    """Monitoring and alerting commands"""
    pass

@monitor.command()
@click.pass_context
def health(ctx):
    """Check overall system health"""
    click.echo("🏥 ETL Framework Health Check")
    click.echo("="*50)
    
    try:
        # Check database connectivity
        db_manager = DatabaseManager(f'mysql_{ctx.obj["ENV"]}', 'mysql')
        db_manager.execute_query("SELECT 1")
        click.echo("✅ Control Database: Connected")
        
        # Check recent pipeline activity
        query = """
        SELECT COUNT(*) as run_count 
        FROM etl_ctrl.run_ledger 
        WHERE run_date >= DATE_SUB(CURRENT_DATE, INTERVAL 1 DAY)
        """
        result = db_manager.execute_query(query)
        run_count = result[0]['run_count']
        click.echo(f"📈 Pipeline Activity (24h): {run_count} runs")
        
        # Check failed runs
        query = """
        SELECT COUNT(*) as failed_count 
        FROM etl_ctrl.run_ledger 
        WHERE run_date >= DATE_SUB(CURRENT_DATE, INTERVAL 1 DAY)
        AND status = 'FAILED'
        """
        result = db_manager.execute_query(query)
        failed_count = result[0]['failed_count']
        
        if failed_count == 0:
            click.echo("✅ Pipeline Failures (24h): None")
        else:
            click.echo(f"⚠️  Pipeline Failures (24h): {failed_count}")
        
        # Overall status
        if failed_count == 0 and run_count > 0:
            click.echo("\n🟢 System Status: HEALTHY")
        elif failed_count > 0 and failed_count / max(run_count, 1) < 0.1:
            click.echo("\n🟡 System Status: WARNING - Some failures detected")
        else:
            click.echo("\n🔴 System Status: CRITICAL - High failure rate")
            
    except Exception as e:
        click.echo(f"❌ Health check failed: {str(e)}")
        click.echo("\n🔴 System Status: CRITICAL - Cannot connect to control database")

@cli.group()
def deploy():
    """Deployment commands"""
    pass

@deploy.command()
@click.option('--env', required=True, help='Target environment')
@click.option('--config-only', is_flag=True, help='Deploy only configurations')
@click.pass_context
def update(ctx, env, config_only):
    """Deploy configuration updates"""
    try:
        config_dir = Path(ctx.obj['CONFIG_DIR']) / 'pipelines'
        
        if not config_dir.exists():
            click.echo("No configuration directory found")
            return
        
        # Validate all configs first
        click.echo("🔍 Validating configurations...")
        invalid_configs = []
        
        for config_file in config_dir.rglob('*.yaml'):
            try:
                ConfigValidator.load_config(str(config_file))
            except Exception as e:
                invalid_configs.append((str(config_file), str(e)))
        
        if invalid_configs:
            click.echo("❌ Found invalid configurations:")
            for config_file, error in invalid_configs:
                click.echo(f"  - {config_file}: {error}")
            return
        
        click.echo("✅ All configurations are valid")
        
        if config_only:
            # Update Kubernetes ConfigMap
            click.echo(f"🚀 Updating configurations in {env} environment...")
            os.system(f"kubectl create configmap pipeline-configs --from-file={config_dir} -n etl-framework-{env} --dry-run=client -o yaml | kubectl apply -f -")
            
            # Restart scheduler to pick up changes
            os.system(f"kubectl rollout restart deployment/etl-framework-scheduler -n etl-framework-{env}")
            
            click.echo("✅ Configuration deployment completed")
        else:
            # Full deployment
            click.echo(f"🚀 Deploying to {env} environment...")
            os.system(f"./scripts/deploy.sh {env}")
            
    except Exception as e:
        click.echo(f"❌ Deployment failed: {str(e)}", err=True)

if __name__ == '__main__':
    cli()


# File: web_ui/app.py
"""
Web UI for ETL Framework Management
"""
from flask import Flask, render_template, request, jsonify, redirect, url_for, flash
from flask_sqlalchemy import SQLAlchemy
from flask_login import LoginManager, UserMixin, login_user, logout_user, login_required, current_user
import os
import json
from datetime import datetime, timedelta
import yaml
import sys

# Add framework to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'etl_framework'))

from etl_framework.core.database_manager import DatabaseManager
from etl_framework.config.schema_validator import ConfigValidator

app = Flask(__name__)
app.config['SECRET_KEY'] = os.environ.get('SECRET_KEY', 'dev-secret-key')
app.config['SQLALCHEMY_DATABASE_URI'] = os.environ.get('DATABASE_URL', 'sqlite:///etl_ui.db')

db = SQLAlchemy(app)
login_manager = LoginManager()
login_manager.init_app(app)
login_manager.login_view = 'login'

# Simple user model for demo
class User(UserMixin, db.Model):
    id = db.Column(db.Integer, primary_key=True)
    username = db.Column(db.String(80), unique=True, nullable=False)
    email = db.Column(db.String(120), unique=True, nullable=False)
    role = db.Column(db.String(20), default='viewer')

@login_manager.user_loader
def load_user(user_id):
    return User.query.get(int(user_id))

# Initialize database manager
try:
    etl_db = DatabaseManager(
        connection_id=os.environ.get('ETL_DB_CONNECTION', 'mysql_prod'),
        database_type='mysql'
    )
except Exception as e:
    print(f"Warning: Could not connect to ETL database: {e}")
    etl_db = None

@app.route('/')
@login_required
def dashboard():
    """Main dashboard"""
    try:
        # Get recent pipeline runs
        recent_runs_query = """
        SELECT dataset_name, run_date, status, 
               TIMESTAMPDIFF(MINUTE, start_time, end_time) as duration_minutes,
               raw_row_count, cur_row_count
        FROM etl_ctrl.run_ledger 
        WHERE run_date >= DATE_SUB(CURRENT_DATE, INTERVAL 7 DAY)
        ORDER BY run_date DESC, start_time DESC
        LIMIT 20
        """
        
        recent_runs = etl_db.execute_query(recent_runs_query) if etl_db else []
        
        # Get pipeline health metrics
        health_query = """
        SELECT 
            COUNT(*) as total_runs,
            SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as successful_runs,
            SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed_runs
        FROM etl_ctrl.run_ledger 
        WHERE run_date >= DATE_SUB(CURRENT_DATE, INTERVAL 7 DAY)
        """
        
        health_metrics = etl_db.execute_query(health_query)[0] if etl_db else {
            'total_runs': 0, 'successful_runs': 0, 'failed_runs': 0
        }
        
        success_rate = (health_metrics['successful_runs'] / max(health_metrics['total_runs'], 1)) * 100
        
        return render_template('dashboard.html', 
                             recent_runs=recent_runs,
                             health_metrics=health_metrics,
                             success_rate=round(success_rate, 1))
        
    except Exception as e:
        flash(f'Error loading dashboard: {str(e)}', 'error')
        return render_template('dashboard.html', recent_runs=[], health_metrics={}, success_rate=0)

@app.route('/pipelines')
@login_required
def pipelines():
    """Pipeline management page"""
    try:
        # Get all datasets from registry
        datasets_query = """
        SELECT dataset_id, domain, dataset_name, description, owner_email, 
               raw_table_name, cur_table_name, is_active
        FROM etl_ctrl.dataset_registry
        ORDER BY domain, dataset_name
        """
        
        datasets = etl_db.execute_query(datasets_query) if etl_db else []
        
        return render_template('pipelines.html', datasets=datasets)
        
    except Exception as e:
        flash(f'Error loading pipelines: {str(e)}', 'error')
        return render_template('pipelines.html', datasets=[])

@app.route('/pipeline/<dataset_id>')
@login_required
def pipeline_detail(dataset_id):
    """Pipeline detail page"""
    try:
        # Get dataset info
        dataset_query = """
        SELECT * FROM etl_ctrl.dataset_registry 
        WHERE dataset_id = %(dataset_id)s
        """
        
        dataset = etl_db.execute_query(dataset_query, {'dataset_id': dataset_id})[0] if etl_db else {}
        
        # Get recent runs
        runs_query = """
        SELECT run_id, run_date, status, start_time, end_time,
               raw_row_count, cur_row_count, gold_row_count, error_message
        FROM etl_ctrl.run_ledger 
        WHERE dataset_name = %(dataset_id)s
        ORDER BY run_date DESC, start_time DESC
        LIMIT 10
        """
        
        runs = etl_db.execute_query(runs_query, {'dataset_id': dataset_id}) if etl_db else []
        
        # Get DQ results
        dq_query = """
        SELECT dr.rule_name, dr.severity, dqr.status, dqr.actual_value, 
               dqr.expected_value, dqr.created_at
        FROM etl_ctrl.dq_rules dr
        LEFT JOIN etl_ctrl.dq_results dqr ON dr.rule_id = dqr.rule_id
        WHERE dr.dataset_id = %(dataset_id)s
        AND dqr.created_at >= DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 7 DAY)
        ORDER BY dqr.created_at DESC
        LIMIT 20
        """
        
        dq_results = etl_db.execute_query(dq_query, {'dataset_id': dataset_id}) if etl_db else []
        
        return render_template('pipeline_detail.html', 
                             dataset=dataset, 
                             runs=runs, 
                             dq_results=dq_results)
        
    except Exception as e:
        flash(f'Error loading pipeline details: {str(e)}', 'error')
        return redirect(url_for('pipelines'))

@app.route('/data_quality')
@login_required
def data_quality():
    """Data quality overview page"""
    try:
        # Get DQ summary by dataset
        dq_summary_query = """
        SELECT dr.dataset_id, dr.severity,
               COUNT(*) as total_rules,
               SUM(CASE WHEN dqr.status = 'PASSED' THEN 1 ELSE 0 END) as passed_rules,
               SUM(CASE WHEN dqr.status = 'FAILED' THEN 1 ELSE 0 END) as failed_rules
        FROM etl_ctrl.dq_rules dr
        LEFT JOIN etl_ctrl.dq_results dqr ON dr.rule_id = dqr.rule_id
        WHERE dqr.created_at >= DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 7 DAY)
        GROUP BY dr.dataset_id, dr.severity
        ORDER BY dr.dataset_id, dr.severity
        """
        
        dq_summary = etl_db.execute_query(dq_summary_query) if etl_db else []
        
        # Get recent failures
        failures_query = """
        SELECT dqr.dataset_id, dr.rule_name, dr.severity, 
               dqr.expected_value, dqr.actual_value, dqr.created_at
        FROM etl_ctrl.dq_results dqr
        JOIN etl_ctrl.dq_rules dr ON dqr.rule_id = dr.rule_id
        WHERE dqr.status = 'FAILED'
        AND dqr.created_at >= DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 7 DAY)
        ORDER BY dqr.created_at DESC
        LIMIT 20
        """
        
        recent_failures = etl_db.execute_query(failures_query) if etl_db else []
        
        return render_template('data_quality.html', 
                             dq_summary=dq_summary,
                             recent_failures=recent_failures)
        
    except Exception as e:
        flash(f'Error loading data quality page: {str(e)}', 'error')
        return render_template('data_quality.html', dq_summary=[], recent_failures=[])

@app.route('/lineage')
@login_required
def lineage():
    """Data lineage visualization page"""
    try:
        # Get lineage data
        lineage_query = """
        SELECT source_name, target_name, transformation_type, row_count,
               MAX(created_at) as last_run
        FROM etl_ctrl.lineage_edges
        WHERE created_at >= DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 30 DAY)
        GROUP BY source_name, target_name, transformation_type
        ORDER BY last_run DESC
        """
        
        lineage_data = etl_db.execute_query(lineage_query) if etl_db else []
        
        # Convert to nodes and edges for visualization
        nodes = set()
        edges = []
        
        for row in lineage_data:
            nodes.add(row['source_name'])
            nodes.add(row['target_name'])
            edges.append({
                'source': row['source_name'],
                'target': row['target_name'],
                'transformation': row['transformation_type'],
                'row_count': row['row_count']
            })
        
        lineage_viz = {
            'nodes': [{'id': node, 'label': node} for node in nodes],
            'edges': edges
        }
        
        return render_template('lineage.html', lineage_data=lineage_viz)
        
    except Exception as e:
        flash(f'Error loading lineage page: {str(e)}', 'error')
        return render_template('lineage.html', lineage_data={'nodes': [], 'edges': []})

@app.route('/api/metrics')
@login_required
def api_metrics():
    """API endpoint for metrics data"""
    try:
        days = request.args.get('days', 7, type=int)
        
        metrics_query = """
        SELECT run_date, 
               COUNT(*) as total_runs,
               SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as successful_runs,
               SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed_runs,
               AVG(TIMESTAMPDIFF(MINUTE, start_time, end_time)) as avg_duration
        FROM etl_ctrl.run_ledger 
        WHERE run_date >= DATE_SUB(CURRENT_DATE, INTERVAL %(days)s DAY)
        GROUP BY run_date
        ORDER BY run_date
        """
        
        metrics = etl_db.execute_query(metrics_query, {'days': days}) if etl_db else []
        
        return jsonify({
            'dates': [str(m['run_date']) for m in metrics],
            'total_runs': [m['total_runs'] for m in metrics],
            'successful_runs': [m['successful_runs'] for m in metrics],
            'failed_runs': [m['failed_runs'] for m in metrics],
            'avg_duration': [float(m['avg_duration']) if m['avg_duration'] else 0 for m in metrics]
        })
        
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/login', methods=['GET', 'POST'])
def login():
    """Login page"""
    if request.method == 'POST':
        username = request.form['username']
        password = request.form['password']
        
        # Simple demo authentication - replace with real auth
        if username == 'admin' and password == 'admin':
            user = User.query.filter_by(username=username).first()
            if not user:
                user = User(username=username, email='admin@company.com', role='admin')
                db.session.add(user)
                db.session.commit()
            
            login_user(user)
            return redirect(url_for('dashboard'))
        else:
            flash('Invalid credentials', 'error')
    
    return render_template('login.html')

@app.route('/logout')
@login_required
def logout():
    """Logout"""
    logout_user()
    return redirect(url_for('login'))

# Error handlers
@app.errorhandler(404)
def not_found(error):
    return render_template('404.html'), 404

@app.errorhandler(500)
def internal_error(error):
    return render_template('500.html'), 500

if __name__ == '__main__':
    with app.app_context():
        db.create_all()
    
    app.run(
        host='0.0.0.0',
        port=int(os.environ.get('PORT', 5000)),
        debug=os.environ.get('FLASK_ENV') == 'development'
    )


# File: web_ui/templates/base.html
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{% block title %}ETL Framework{% endblock %}</title>
    <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.1.3/dist/css/bootstrap.min.css" rel="stylesheet">
    <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.0.0/css/all.min.css" rel="stylesheet">
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        .sidebar {
            height: 100vh;
            position: fixed;
            top: 0;
            left: 0;
            width: 250px;
            background-color: #2c3e50;
            color: white;
            padding-top: 20px;
            z-index: 1000;
        }
        .sidebar a {
            color: #ecf0f1;
            text-decoration: none;
            padding: 15px 20px;
            display: block;
            transition: background-color 0.3s;
        }
        .sidebar a:hover, .sidebar a.active {
            background-color: #34495e;
            color: white;
        }
        .main-content {
            margin-left: 250px;
            padding: 20px;
        }
        .navbar {
            margin-left: 250px;
            background-color: #34495e !important;
        }
        .status-badge {
            font-size: 0.8em;
            padding: 0.25em 0.5em;
        }
        .status-success { background-color: #28a745; }
        .status-failed { background-color: #dc3545; }
        .status-running { background-color: #ffc107; }
        .status-warning { background-color: #fd7e14; }
    </style>
</head>
<body>
    <!-- Sidebar -->
    <div class="sidebar">
        <h4 class="text-center mb-4">
            <i class="fas fa-cogs"></i> ETL Framework
        </h4>
        <nav>
            <a href="{{ url_for('dashboard') }}" class="{% if request.endpoint == 'dashboard' %}active{% endif %}">
                <i class="fas fa-tachometer-alt"></i> Dashboard
            </a>
            <a href="{{ url_for('pipelines') }}" class="{% if request.endpoint == 'pipelines' %}active{% endif %}">
                <i class="fas fa-stream"></i> Pipelines
            </a>
            <a href="{{ url_for('data_quality') }}" class="{% if request.endpoint == 'data_quality' %}active{% endif %}">
                <i class="fas fa-check-circle"></i> Data Quality
            </a>
            <a href="{{ url_for('lineage') }}" class="{% if request.endpoint == 'lineage' %}active{% endif %}">
                <i class="fas fa-project-diagram"></i> Lineage
            </a>
            <div class="mt-4 pt-4" style="border-top: 1px solid #34495e;">
                <a href="{{ url_for('logout') }}">
                    <i class="fas fa-sign-out-alt"></i> Logout
                </a>
            </div>
        </nav>
    </div>

    <!-- Top Navigation -->
    <nav class="navbar navbar-expand-lg navbar-dark bg-dark">
        <div class="container-fluid">
            <span class="navbar-text">
                Welcome, {{ current_user.username if current_user.is_authenticated else 'Guest' }}
            </span>
            <div class="navbar-nav ms-auto">
                <span class="navbar-text me-3">
                    <i class="fas fa-clock"></i> {{ moment().format('YYYY-MM-DD HH:mm') }}
                </span>
            </div>
        </div>
    </nav>

    <!-- Main Content -->
    <div class="main-content">
        <!-- Flash Messages -->
        {% with messages = get_flashed_messages(with_categories=true) %}
            {% if messages %}
                {% for category, message in messages %}
                    <div class="alert alert-{{ 'danger' if category == 'error' else category }} alert-dismissible fade show" role="alert">
                        {{ message }}
                        <button type="button" class="btn-close" data-bs-dismiss="alert"></button>
                    </div>
                {% endfor %}
            {% endif %}
        {% endwith %}

        {% block content %}{% endblock %}
    </div>

    <script src="https://cdn.jsdelivr.net/npm/bootstrap@5.1.3/dist/js/bootstrap.bundle.min.js"></script>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/moment.js/2.29.4/moment.min.js"></script>
    {% block scripts %}{% endblock %}
</body>
</html>


# File: web_ui/templates/dashboard.html
{% extends "base.html" %}

{% block title %}Dashboard - ETL Framework{% endblock %}

{% block content %}
<div class="row">
    <div class="col-md-12">
        <h1><i class="fas fa-tachometer-alt"></i> Dashboard</h1>
        <p class="lead">Overview of ETL pipeline performance and health</p>
    </div>
</div>

<!-- Metrics Cards -->
<div class="row mb-4">
    <div class="col-md-3">
        <div class="card bg-primary text-white">
            <div class="card-body">
                <div class="d-flex justify-content-between">
                    <div>
                        <h4>{{ health_metrics.total_runs or 0 }}</h4>
                        <p class="mb-0">Total Runs (7d)</p>
                    </div>
                    <div>
                        <i class="fas fa-play fa-2x"></i>
                    </div>
                </div>
            </div>
        </div>
    </div>
    <div class="col-md-3">
        <div class="card bg-success text-white">
            <div class="card-body">
                <div class="d-flex justify-content-between">
                    <div>
                        <h4>{{ health_metrics.successful_runs or 0 }}</h4>
                        <p class="mb-0">Successful</p>
                    </div>
                    <div>
                        <i class="fas fa-check fa-2x"></i>
                    </div>
                </div>
            </div>
        </div>
    </div>
    <div class="col-md-3">
        <div class="card bg-danger text-white">
            <div class="card-body">
                <div class="d-flex justify-content-between">
                    <div>
                        <h4>{{ health_metrics.failed_runs or 0 }}</h4>
                        <p class="mb-0">Failed</p>
                    </div>
                    <div>
                        <i class="fas fa-times fa-2x"></i>
                    </div>
                </div>
            </div>
        </div>
    </div>
    <div class="col-md-3">
        <div class="card bg-info text-white">
            <div class="card-body">
                <div class="d-flex justify-content-between">
                    <div>
                        <h4>{{ success_rate }}%</h4>
                        <p class="mb-0">Success Rate</p>
                    </div>
                    <div>
                        <i class="fas fa-percentage fa-2x"></i>
                    </div>
                </div>
            </div>
        </div>
    </div>
</div>

<!-- Charts Row -->
<div class="row mb-4">
    <div class="col-md-8">
        <div class="card">
            <div class="card-header">
                <h5><i class="fas fa-chart-line"></i> Pipeline Runs Over Time</h5>
            </div>
            <div class="card-body">
                <canvas id="runsChart" height="100"></canvas>
            </div>
        </div>
    </div>
    <div class="col-md-4">
        <div class="card">
            <div class="card-header">
                <h5><i class="fas fa-chart-pie"></i> Success Rate</h5>
            </div>
            <div class="card-body">
                <canvas id="successChart" height="200"></canvas>
            </div>
        </div>
    </div>
</div>

<!-- Recent Runs Table -->
<div class="row">
    <div class="col-md-12">
        <div class="card">
            <div class="card-header">
                <h5><i class="fas fa-list"></i> Recent Pipeline Runs</h5>
            </div>
            <div class="card-body">
                {% if recent_runs %}
                <div class="table-responsive">
                    <table class="table table-striped">
                        <thead>
                            <tr>
                                <th>Dataset</th>
                                <th>Date</th>
                                <th>Status</th>
                                <th>Duration</th>
                                <th>Raw Rows</th>
                                <th>Cur Rows</th>
                                <th>Actions</th>
                            </tr>
                        </thead>
                        <tbody>
                            {% for run in recent_runs %}
                            <tr>
                                <td>
                                    <a href="{{ url_for('pipeline_detail', dataset_id=run.dataset_name) }}">
                                        {{ run.dataset_name }}
                                    </a>
                                </td>
                                <td>{{ run.run_date }}</td>
                                <td>
                                    <span class="badge status-badge status-{{ run.status.lower() }}">
                                        {{ run.status }}
                                    </span>
                                </td>
                                <td>{{ run.duration_minutes or 'N/A' }}m</td>
                                <td>{{ "{:,}".format(run.raw_row_count) if run.raw_row_count else '0' }}</td>
                                <td>{{ "{:,}".format(run.cur_row_count) if run.cur_row_count else '0' }}</td>
                                <td>
                                    <a href="{{ url_for('pipeline_detail', dataset_id=run.dataset_name) }}" 
                                       class="btn btn-sm btn-outline-primary">
                                        View Details
                                    </a>
                                </td>
                            </tr>
                            {% endfor %}
                        </tbody>
                    </table>
                </div>
                {% else %}
                <p class="text-muted">No recent pipeline runs found.</p>
                {% endif %}
            </div>
        </div>
    </div>
</div>
{% endblock %}

{% block scripts %}
<script>
// Load metrics data and render charts
fetch('/api/metrics?days=7')
    .then(response => response.json())
    .then(data => {
        // Runs over time chart
        const runsCtx = document.getElementById('runsChart').getContext('2d');
        new Chart(runsCtx, {
            type: 'line',
            data: {
                labels: data.dates,
                datasets: [{
                    label: 'Successful Runs',
                    data: data.successful_runs,
                    borderColor: '#28a745',
                    backgroundColor: 'rgba(40, 167, 69, 0.1)',
                    tension: 0.4
                }, {
                    label: 'Failed Runs',
                    data: data.failed_runs,
                    borderColor: '#dc3545',
                    backgroundColor: 'rgba(220, 53, 69, 0.1)',
                    tension: 0.4
                }]
            },
            options: {
                responsive: true,
                plugins: {
                    legend: {
                        position: 'top',
                    }
                },
                scales: {
                    y: {
                        beginAtZero: true
                    }
                }
            }
        });

        // Success rate pie chart
        const successCtx = document.getElementById('successChart').getContext('2d');
        const totalSuccess = data.successful_runs.reduce((a, b) => a + b, 0);
        const totalFailed = data.failed_runs.reduce((a, b) => a + b, 0);
        
        new Chart(successCtx, {
            type: 'doughnut',
            data: {
                labels: ['Successful', 'Failed'],
                datasets: [{
                    data: [totalSuccess, totalFailed],
                    backgroundColor: ['#28a745', '#dc3545']
                }]
            },
            options: {
                responsive: true,
                plugins: {
                    legend: {
                        position: 'bottom',
                    }
                }
            }
        });
    })
    .catch(error => console.error('Error loading metrics:', error));
</script>
{% endblock %}


# File: setup/requirements-ui.txt
# Web UI Requirements
Flask==2.3.3
Flask-SQLAlchemy==3.0.5
Flask-Login==0.6.3
Jinja2==3.1.2
Werkzeug==2.3.7
gunicorn==21.2.0
python-dotenv==1.0.0

# CLI Requirements
click==8.1.7
tabulate==0.9.0
colorama==0.4.6
rich==13.6.0

# Additional utilities
requests==2.31.0
PyYAML==6.0.1
pandas==2.0.3
