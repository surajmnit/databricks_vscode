"""
Development runner for AB2D Bronze ingestion.
Use this for fast iteration in DEV environment.
DO NOT use in PROD - use the decorated version instead.
"""

import os
import sys
import json
from datetime import datetime

# Import your production functions
from bronze_less_updated import (
    discover_new_files,
    unzip_and_transform_data,
    cleanup_staging,
    archive_processed_files,
    etl_job,
    logger,
    spark,
    dbutils
)

# from pbmdata.core.common.utils import env
env = 'dev'  # Hardcoded for development

def load_dev_configuration() -> dict:
    """Load dev-specific configuration"""
    config = json.loads('conf/dev/configs/ab2d_config_dev.json')
    logger.info(f"[DEV MODE] Loaded dev configuration for environment: {env}")
    return config

def run_dev_pipeline():
    """
    Development pipeline runner - no decorators, direct execution.
    Perfect for quick iterations and testing.
    """
    logger.info("=" * 80)
    logger.info("RUNNING IN DEVELOPMENT MODE")
    logger.info("=" * 80)
    
    # Load configuration
    config = load_dev_configuration()
    
    # Extract parameters
    inbound_path = config["inbound_path"]
    processed_path = config["processed_path"]
    delta_table_path = config["bronze_table_name"]
    audit_table = config["bronze_audit_table"]
    
    logger.info(f"Inbound Path: {inbound_path}")
    logger.info(f"Processed Path: {processed_path}")
    logger.info(f"Target Table: {delta_table_path}")
    logger.info(f"Audit Table: {audit_table}")
    
    # Run the ETL job
    start_time = datetime.now()
    try:
        etl_job(spark, inbound_path, processed_path, delta_table_path, audit_table)
        
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()
        
        logger.info("=" * 80)
        logger.info(f"✓ DEV PIPELINE COMPLETED SUCCESSFULLY")
        logger.info(f"Duration: {duration:.2f} seconds")
        logger.info("=" * 80)
        
    except Exception as e:
        logger.error("=" * 80)
        logger.error(f"✗ DEV PIPELINE FAILED")
        logger.error(f"Error: {e}")
        logger.error("=" * 80)
        raise

def test_individual_function():
    """
    Test individual functions for debugging.
    Uncomment the function you want to test.
    """
    config = load_dev_configuration()
    
    # Test 1: File Discovery
    logger.info("Testing file discovery...")
    files = discover_new_files(config["inbound_path"])
    logger.info(f"Found files: {files}")
    
    # Test 2: Data Transformation (uncomment to test)
    # if files:
    #     df, staging_dbfs, staging_local = unzip_and_transform_data(
    #         spark, files, config["bronze_table_name"], config["bronze_audit_table"]
    #     )
    #     logger.info(f"Transformed records: {df.count()}")
    #     cleanup_staging(staging_dbfs, staging_local)
    
    # Test 3: Check if table exists
    # try:
    #     existing_data = spark.table(config["bronze_table_name"])
    #     logger.info(f"Existing records in table: {existing_data.count()}")
    # except Exception as e:
    #     logger.info(f"Table doesn't exist yet: {e}")

if __name__ == "__main__":
    print("\n" + "=" * 80)
    print("AB2D BRONZE INGESTION - DEVELOPMENT RUNNER")
    print("=" * 80 + "\n")
    
    import sys
    
    mode = sys.argv[1] if len(sys.argv) > 1 else "full"
    
    if mode == "test":
        logger.info("Running in TEST mode - individual function testing")
        test_individual_function()
    else:
        logger.info("Running in FULL mode - complete pipeline")
        run_dev_pipeline()