import pandas as pd
import numpy as np
import logging
import time
import yaml
import os
import sys
from datetime import datetime




#logging setup
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

def setup_logging(config):
    log_config = config.get('logging', {})
    log_level = getattr(logging, log_config.get('level', 'INFO'))
    log_dir = os.path.join(SCRIPT_DIR, log_config.get('log_dir', 'logs'))
    log_file = log_config.get('log_file', 'pipeline.log')
    
    os.makedirs(log_dir, exist_ok=True)
    
    logging.basicConfig(
        level=log_level,
        format='%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
        handlers=[
            logging.FileHandler(os.path.join(log_dir, log_file) ),
            logging.StreamHandler(sys.stdout)
        ]
    )
    return logging.getLogger(__name__)


# Config loading
def load_config(config_path=None):
    
    if config_path is None:
        config_path = os.path.join(SCRIPT_DIR, 'config.yaml')
    
    if not os.path.exists(config_path):
        print(f"Warning: Config file not found at {config_path}, using default")
        return {}    
    
    with open(config_path, 'r') as f:
        return yaml.safe_load(f)


def retry(max_retries=3, delay=2):
    """Simple retry decorator with exponential backoff"""
    def decorator(func):
        def wrapper(*args, **kwargs):
            logger = logging.getLogger(__name__)
            for attempt in range(1, max_retries + 1):
                try:
                    return func(*args,**kwargs)
                except Exception as e:
                    if attempt == max_retries:
                        logger.error(f"Failed after {max_retries} attempts: {e}")
                        raise
                    wait = delay * (2 ** (attempt - 1))
                    logger.warning(f"Attempt {attempt}/{max_retries} failed: {e}. Retrying in {wait}")
                    time.sleep(wait)
        return wrapper
    return decorator   


# Pipeline steps
@retry(max_retries=3, delay=2)
def load_data(filepath, logger):
    logger.info("========= STEP 1: LOADING DATA FROM CSV ============")
    try:
        df = pd.read_csv(filepath)
        logger.info(f"Loaded {df.shape[0]} rows, {df.shape[1]} columns from {os.path.basename(filepath)}") 
        
    
    except FileNotFoundError:    
            logger.exception(f"File not found: {filepath}")
            raise
    except pd.errors.EmptyDataError:
        logger.exception(f"CSV file is empty: {filepath}")
        raise
    except pd.errors.ParserError:
        logger.exception(f"Unable to parse CSV: {filepath}") 
        raise      
    
    else:
        logger.info(f"Loaded {df.shape[0]} rows, {df.shape[1]} columns from {os.path.basename(filepath)}") 
        logger.info(f"==== Extraction of Data is Complete =======")    
        
        return df   
    
# Validate the data
def validate_data(df, config, logger):
    """STEP 2: Validate raw data"""
    logger.info("======= STEP 2: VALIDATE DATA ======")
    
    cleaning = config.get("cleaning", {})
    required = cleaning.get("required_columns", [])
    
    #check if the required columns exist
    
    missing_cols = [col for col in required if col not in df.columns]
    if missing_cols:
        logger.error(f"Missing required columns: {missing_cols}")
        raise ValueError(f"Missing required columns: {missing_cols}")
    
    # log initial data quality
    null_count = df.isnull().sum().sum()
    dop_count = df.duplicated().sum()
    logger.info(f" Nulls found: {null_count}")
    logger.info(f" Duplicates found: {dop_count}")
    logger.info(f" Data types: {dict(df.dtypes.value_counts())}")
    
    return df 

# Clean the data

def clean_data(df, config, logger): 
    """STEP 3: Clean the data"""
    
    logger.info(f"========= STEP 3: CLEAN DATA =========")
    initial_rows = len(df)
    
    try:
        cleaning = config.get('cleaning', {})
        min_qty = cleaning.get('min_quantity', 1)
        min_price = cleaning.get('min_price',0.01)
        
        #drop exact duplicates
        df = df.drop_duplicates()
        logger.info(f" Removed {initial_rows - len(df):,} duplicate rows")
        
        #drop rows with null order_id or product
        before = len(df)
        df = df.dropna(subset=["order_id", "product"])
        logger.info(f" Removed {before - len(df):,} rows with null order_id or product")
        
        #filter invalid quantity and  price
        before = len(df)
        df["quantity"] = pd.to_numeric(df["quantity"], errors='coerce')
        df["unit_price"] = pd.to_numeric(df["unit_price"], errors='coerce')
        df = df[(df["quantity"]>= min_qty) & (df["unit_price"]>=min_price)] 
        logger.info(f" Removed {before -len(df):,} rows with invalid quantity/price")
        
        #standardizing text 
        
        text_cols = ['customer_name', 'product', 'status', 'region']
        for col in text_cols:
            if col in df.columns:
                df[col] = df[col].astype(str).str.strip().str.title()
                df[col] = df[col].replace(['None', 'Nan', ''], np.nan)
        logger.info(" Standardized text columns (Title Case)") 
        
        # Fill remaining nulls
        df["customer_name"] = df["customer_name"].fillna("Unknown")
        df["email"] = df["email"].fillna("no-email@unknown.com")
        df["status"] = df["status"].fillna("Unknown")
        df["region"] = df["region"].fillna("Unknown")
        logger.info(" Filled remaining nulls with defaults")
        
    except Exception:
        logger.exception(f"Unexpected Error occured during data cleaning")
        raise
    
    else:
        logger.info(f"Rows remaining: {len(df):,} \n Initials rows: {initial_rows:,}")
        logger.info("====== Cleaning is complete ==========")
        return df 
    

# enrich the data
def enrich_data(df, logger):
    """Step 4: Add calculated columns."""
    logger.info("===== STEP 4: ENRICH DATA ========")

    try:
        # Total price
        df['total_price'] = df['quantity'] * df['unit_price']
        logger.info("  Added: total_price = quantity × unit_price")

        # Order month
        df['order_date'] = pd.to_datetime(df['order_date'], errors='coerce')
        df['order_month'] = df['order_date'].dt.to_period('M').astype(str)
        logger.info("  Added: order_month")

        # Revenue tier
        df['revenue_tier'] = pd.cut(
            df['total_price'],
            bins=[0, 50, 200, 500, float('inf')],
            labels=['Small', 'Medium', 'Large', 'Enterprise']
        )
        logger.info("  Added: revenue_tier (Small/Medium/Large/Enterprise)")

        

    except Exception:
        logger.exception("Enrichment failed")  
        raise
    
    else:  
        logger.info("=== Enrichment complete =======")
        return df          
        
# summary 
def generate_summary(df, logger):
    """Step 5: Log summary statistics."""
    logger.info("======== STEP 5: SUMMARY =========")

    total_revenue = df['total_price'].sum()
    avg_order = df['total_price'].mean()
    total_orders = len(df)

    logger.info(f"  Total orders: {total_orders:,}")
    logger.info(f"  Total revenue: ${total_revenue:,.2f}")
    logger.info(f"  Average order value: ${avg_order:,.2f}")

    # Top products
    logger.info("  Top 5 products by revenue:")
    top = df.groupby('product')['total_price'].sum().sort_values(ascending=False).head()
    for product, revenue in top.items():
        logger.info(f"    {product}: ${revenue:,.2f}")

    # Revenue by region
    logger.info("  Revenue by region:")
    by_region = df.groupby('region')['total_price'].sum().sort_values(ascending=False)
    for region, revenue in by_region.items():
        logger.info(f"    {region}: ${revenue:,.2f}")

    # Status breakdown
    logger.info("  Order status breakdown:")
    status_counts = df['status'].value_counts()
    for status, count in status_counts.items():
        logger.info(f"    {status}: {count:,}")

    return df

# Save the output file
def save_output(df, config, logger):
    """Step 6: Save cleaned data."""
    logger.info("===== STEP 6: SAVE OUTPUT =======")

    output_dir = os.path.join(SCRIPT_DIR, config.get('data', {}).get('output_dir', 'output'))
    os.makedirs(output_dir, exist_ok=True)

    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_file = os.path.join(output_dir, f'cleaned_sales_{timestamp}.csv')

    df.to_csv(output_file, index=False)
    logger.info(f"  Saved: {output_file} ({len(df):,} rows)")
    return output_file


# Main pipeline

def run_pipeline():
    """Execute the full e-commerce pipeline."""
    start_time = time.perf_counter()

    # Load config
    config = load_config()

    # Setup logging
    logger = setup_logging(config)

    logger.info("=" * 60)
    logger.info("E-COMMERCE SALES PIPELINE — START")
    logger.info(f"Run time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 60)

    try:
        # Build file path
        data_config = config.get('data', {})
        input_dir = data_config.get('input_dir', 'data')
        input_file = data_config.get('input_file', 'ecommerce_sales.csv')
        filepath = os.path.join(SCRIPT_DIR, input_dir, input_file)

        # Run pipeline steps
        df = load_data(filepath, logger)
        df = validate_data(df, config, logger)
        df = clean_data(df, config, logger)
        df = enrich_data(df, logger)
        df = generate_summary(df, logger)
        output = save_output(df, config, logger)

        # Success
        elapsed = time.perf_counter() - start_time
        logger.info("=" * 60)
        logger.info(f"PIPELINE COMPLETE — SUCCESS")
        logger.info(f"  Rows processed: {len(df):,}")
        logger.info(f"  Output: {output}")
        logger.info(f"  Duration: {elapsed:.2f} seconds")
        logger.info("=" * 60)

        return df
        
    except Exception:
        logger.critical("Pipeline failed") 
        raise
    

if __name__ == "__main__":
    run_pipeline()
    