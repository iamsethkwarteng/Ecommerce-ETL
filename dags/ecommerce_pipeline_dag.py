from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

# Add pipeline to path
sys.path.insert(0, '/opt/airflow/pipeline')


# ============================================
# TASK FUNCTIONS
# ============================================

def check_data(**kwargs):
    """Verify the source data file exists."""
    filepath = '/opt/airflow/data/ecommerce_sales.csv'
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"Data file not found: {filepath}")
    size = os.path.getsize(filepath)
    print(f"Data file verified: {filepath} ({size:,} bytes)")
    return filepath


def run_etl(**kwargs):
    """Run the full e-commerce cleaning pipeline."""
    # Override SCRIPT_DIR so paths resolve inside the container
    import ecommerce_pipeline as ep
    ep.SCRIPT_DIR = '/opt/airflow'

    config = ep.load_config('/opt/airflow/pipeline/config.yaml')
    logger = ep.setup_logging(config)

    # Override data paths for container
    config['data'] = {
        'input_dir': 'data',
        'input_file': 'ecommerce_sales.csv',
        'output_dir': 'output',
    }

    filepath = '/opt/airflow/data/ecommerce_sales.csv'

    df = ep.load_data(filepath, logger)
    df = ep.validate_data(df, config, logger)
    df = ep.clean_data(df, config, logger)
    df = ep.enrich_data(df, logger)
    df = ep.generate_summary(df, logger)
    output = ep.save_output(df, config, logger)

    print(f"Pipeline completed — {len(df):,} rows → {output}")


def final_report(**kwargs):
    """Generate and log the final pipeline report."""
    print("=" * 60)
    print("MINI PROJECT — FINAL REPORT")
    print("=" * 60)
    print(f"Pipeline: E-Commerce Sales ETL")
    print(f"Run date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Status: SUCCESS")
    print(f"Skills used: Logging, Error Handling, Config,")
    print(f"  Retry, Docker, Airflow")
    print("=" * 60)
    print("MODULE 5 COMPLETE!")
    print("=" * 60)


# ============================================
# DAG DEFINITION
# ============================================

default_args = {
    'owner': 'data-engineer',
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    'ecommerce_pipeline',
    default_args=default_args,
    description='E-Commerce Sales ETL — Module 05 Mini Project',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['mini-project', 'etl', 'ecommerce'],
) as dag:

    check = PythonOperator(
        task_id='check_data',
        python_callable=check_data,
    )

    etl = PythonOperator(
        task_id='run_etl',
        python_callable=run_etl,
    )

    report = PythonOperator(
        task_id='final_report',
        python_callable=final_report,
    )

    check >> etl >> report