import os
import shutil
import sys
import json
import uuid
from typing import List, Optional, Tuple
from datetime import datetime

from pbmdata.core.common.utils import env, adb_constants, env_constants, load_internal_text, get_dbutils
from pbmdata.core.job import ETLJob
from pbmdata.core.task import ETLTask
from pbmdata.core.common.logger import get_logger
from pbmdata.core.spark import getSparkSession
from pbmdata.jobs.ab2d.utils import log_audit_record

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import lit, current_timestamp, col, input_file_name, reverse, split


# Initialize core components
logger = get_logger()
spark = getSparkSession()
dbutils = get_dbutils()


def load_configuration() -> dict:
    """
    Load and parse the AB2D configuration file for the current environment.
    
    Returns:
        dict: Parsed configuration dictionary
        
    Raises:
        SystemExit: If configuration cannot be loaded or parsed
    """
    try:
        conf_file = load_internal_text(f"conf.{env}.configs", "ab2d_config.json")
        config = json.loads(conf_file)
        logger.info(f"Successfully loaded configuration for environment: {env}")
        return config
    except Exception as e:
        logger.error(f"Failed to load configuration file 'ab2d_config.json': {e}")
        sys.exit("FATAL: Job aborted due to configuration failure")


# Load configuration at module level
config = load_configuration()


@ETLJob(
    name=f"ab2d_ingest_bronze_job_{env}",
    job_cluster_policy_udap=adb_constants.CLUSTER_POLICY.get(env, env_constants.DEV),
)
def ab2d_ingest_bronze_job(self):
    """
    ETL Job definition for AB2D Bronze layer data ingestion.
    Processes zip files containing NDJSON data and loads them into Delta tables.
    """
    logger.info(f"Initializing AB2D Bronze ingestion job for {env} environment")


def discover_new_files(inbound_path: str) -> Optional[List[str]]:
    """
    Discover new zip files in the inbound directory for processing.

    Args:
        inbound_path: ADLS path to scan for new files

    Returns:
        List of file paths to process, or None if no files found
    """
    logger.info(f"Scanning inbound directory: {inbound_path}")
    
    try:
        all_files = dbutils.fs.ls(inbound_path)
        zip_files = [f.path for f in all_files if f.name.endswith(".zip")]
        
        if not zip_files:
            logger.info("No new zip files found for processing")
            return None
            
        logger.info(f"Found {len(zip_files)} zip files for processing")
        return zip_files
        
    except Exception as e:
        logger.warning(f"Inbound directory '{inbound_path}' is inaccessible or empty: {e}")
        return None


def unzip_and_transform_data(
    spark: SparkSession, 
    file_paths: List[str], 
    delta_table_full_name: str, 
    audit_table: str
) -> Tuple[DataFrame, str, str]:
    """
    Extract zip files and transform NDJSON content into Bronze layer format.

    Args:
        spark: Active Spark session
        file_paths: List of zip file paths to process
        delta_table_full_name: Target Delta table name
        audit_table: Audit table name for logging

    Returns:
        Tuple containing:
        - Transformed DataFrame ready for Bronze layer
        - DBFS staging path for cleanup
        - Local staging path for cleanup
    """
    start_time = datetime.now()
    batch_id = str(uuid.uuid4())
    file_name = os.path.basename(file_paths[0])
    
    # Setup staging directories
    staging_root_dbfs = f"dbfs:/tmp/ndjson_ingest/{batch_id}"
    staging_root_local = f"/dbfs/tmp/ndjson_ingest/{batch_id}"
    staged_zip_dbfs = f"{staging_root_dbfs}/{file_name}"
    staged_zip_local = f"{staging_root_local}/{file_name}"
    extract_dbfs = f"{staging_root_dbfs}/extract"
    extract_local = f"{staging_root_local}/extract"
    
    logger.info(f"Processing batch {batch_id} for file: {file_name}")
    
    try:
        # Clean and create staging directories
        try:
            dbutils.fs.rm(staging_root_dbfs, recurse=True)
        except Exception:
            pass  # Directory may not exist
            
        dbutils.fs.mkdirs(staging_root_dbfs)
        os.makedirs(extract_local, exist_ok=True)
        
        # Copy zip file to staging
        logger.debug(f"Copying {file_name} to staging area")
        dbutils.fs.cp(file_paths[0], staged_zip_dbfs)
        
        # Extract zip file
        unzip_cmd = f"unzip -o {staged_zip_local} -d {extract_local}"
        exit_code = os.system(unzip_cmd)
        
        if exit_code != 0:
            raise RuntimeError(f"Zip extraction failed with exit code {exit_code}")
        
        # Read and transform NDJSON files
        logger.debug("Reading and transforming NDJSON content")
        df = (
            spark.read.text(f"{extract_dbfs}/*.ndjson")
            .filter(col("value") != "")
            .withColumnRenamed("value", "raw_json_payload")
            .withColumn("source_zip_file", lit(file_name))
            .withColumn("source_ndjson_file", reverse(split(input_file_name(), "/"))[0])
            .withColumn("raw_ingestion_ts", current_timestamp())
            .withColumn("batch_id", lit(batch_id))
            .select("batch_id", "raw_ingestion_ts", "raw_json_payload", "source_zip_file", "source_ndjson_file")
        )
        
        total_processed = df.count()
        
        # Log audit record
        log_audit_record(
            spark,
            batch_id,
            "Claims",
            file_name,
            delta_table_full_name,
            total_processed,
            json.dumps({"total_processed": total_processed}, indent=2),
            "Success",
            audit_table,
            start_time,
        )
        
        logger.info(f"Successfully processed {total_processed} records in batch {batch_id}")
        return df, staging_root_dbfs, staging_root_local
        
    except Exception as e:
        logger.error(f"Data transformation failed for batch {batch_id}: {e}", exc_info=True)
        # Return empty DataFrame to trigger cleanup and job failure
        empty_df = spark.range(0).limit(0)
        return empty_df, staging_root_dbfs, staging_root_local


def cleanup_staging(staging_root_dbfs: str, staging_root_local: str) -> None:
    """
    Clean up staging directories from both DBFS and local filesystem.

    Args:
        staging_root_dbfs: DBFS staging directory path
        staging_root_local: Local staging directory path
    """
    # Clean DBFS staging
    try:
        dbutils.fs.rm(staging_root_dbfs, recurse=True)
        logger.debug(f"Cleaned DBFS staging: {staging_root_dbfs}")
    except Exception as e:
        logger.warning(f"Failed to clean DBFS staging {staging_root_dbfs}: {e}")

    # Clean local staging
    try:
        if os.path.exists(staging_root_local):
            shutil.rmtree(staging_root_local)
            logger.debug(f"Cleaned local staging: {staging_root_local}")
    except Exception as e:
        logger.warning(f"Failed to clean local staging {staging_root_local}: {e}")


def archive_processed_files(processed_files: List[str], archive_path: str) -> None:
    """
    Move successfully processed files to archive directory.

    Args:
        processed_files: List of file paths to archive
        archive_path: Destination archive directory
    """
    logger.info(f"Archiving {len(processed_files)} processed files")
    
    for file_path in processed_files:
        file_name = os.path.basename(file_path)
        destination_path = os.path.join(archive_path, file_name)
        
        try:
            dbutils.fs.mv(file_path, destination_path)
            logger.debug(f"Archived file: {file_name}")
        except Exception as e:
            logger.error(f"Failed to archive {file_path}: {e}")


def etl_job(
    spark: SparkSession, 
    inbound_path: str, 
    processed_path: str, 
    delta_table_full_name: str, 
    audit_table: str
) -> None:
    """
    Orchestrate the complete ETL pipeline for AB2D Bronze ingestion.

    Args:
        spark: Spark session instance
        inbound_path: Source directory for zip files
        processed_path: Archive directory for processed files
        delta_table_full_name: Target Delta table name
        audit_table: Audit table for process tracking
    """
    logger.info("Starting AB2D Bronze ingestion ETL pipeline")

    # Step 1: File Discovery
    files_to_process = discover_new_files(inbound_path)
    if not files_to_process:
        logger.info("ETL pipeline completed: No files to process")
        return

    # Step 2: Data Transformation
    try:
        bronze_df, staging_dbfs, staging_local = unzip_and_transform_data(
            spark, files_to_process, delta_table_full_name, audit_table
        )
        
        if bronze_df.rdd.isEmpty():
            cleanup_staging(staging_dbfs, staging_local)
            raise RuntimeError("Data transformation produced no records")
            
    except Exception as e:
        logger.error(f"Data transformation stage failed: {e}", exc_info=True)
        sys.exit("FATAL: Data transformation failed")

    # Step 3: Data Loading
    try:
        logger.info(f"Writing data to Delta table: {delta_table_full_name}")
        bronze_df.write.format("delta").mode("append").saveAsTable(delta_table_full_name)
        logger.info("Successfully wrote data to Delta table")
        
    except Exception as e:
        logger.error(f"Delta table write operation failed: {e}", exc_info=True)
        cleanup_staging(staging_dbfs, staging_local)
        sys.exit("FATAL: Delta write operation failed")

    # Step 4: Cleanup and Archiving
    try:
        cleanup_staging(staging_dbfs, staging_local)
        archive_processed_files(files_to_process, processed_path)
        logger.info("ETL pipeline completed successfully")
        
    except Exception as e:
        logger.error(f"Cleanup/archiving failed: {e}", exc_info=True)


@ETLTask(name=f"ab2d_ingest_bronze_task_{env}", job=ab2d_ingest_bronze_job)
def ab2d_ingest_bronze_task(self):
    """
    ETL Task for orchestrating AB2D Bronze layer ingestion.
    Reads environment-specific configuration and executes the ETL pipeline.
    """
    task_name = "ab2d_ingest_bronze_task"
    logger.info(f"Executing task: {task_name}")

    # Extract configuration parameters
    inbound_path = config["inbound_path"]
    processed_path = config["processed_path"]
    delta_table_path = config["bronze_table_name"]
    audit_table = config["bronze_audit_table"]

    # Execute ETL pipeline
    etl_job(spark, inbound_path, processed_path, delta_table_path, audit_table)
    logger.info(f"Task {task_name} completed successfully")


if __name__ == "__main__":
    logger.info(f"Starting AB2D Bronze ingestion script: {__file__}")
    
    try:
        task_instance = ab2d_ingest_bronze_task
        logger.info(f"Executing task: {task_instance.name}")
        task_instance.execute()
        logger.info("Script execution completed successfully")
        
    except Exception as e:
        logger.error(f"Script execution failed: {e}", exc_info=True)
        raise