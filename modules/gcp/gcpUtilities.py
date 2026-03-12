from airflow.decorators import task, dag
from airflow.exceptions import AirflowSkipException
from datetime import datetime
import subprocess
import pandas as pd
import io
import os
from pathlib import Path

# Custom Imports 
from BQ_GCS_OKR.modules.sql import sqlUtilities
from BQ_GCS_OKR.modules.utils import cliUtilities
from BQ_GCS_OKR.modules.validations import validationUtilities


#DATE RETRIEVAL
dateNow = datetime.now().date().strftime("%Y-%m-%d")
MonthNow = datetime.now().date().strftime("%Y-%m")

# Function for GCloud Project
@task
def setgcpConfig(config, logger):
    """
    Function for GCloud Authentication.
    Stops the DAG completely if gcsAccount or gcsprojectID are missing.
    """
    try:
        # Safely fetch values
        account = getattr(config, "gcsAccount", None)
        project = getattr(config, "gcsprojectID", None)

        # Validate existence and non-empty values
        if not account or not project:
            msg = "gcsAccount and gcsprojectID must be defined and not empty in YAML config."
            logger.error(msg)
            # Raising AirflowSkipException will skip the task but DAG continues
            # We want to fail the task so DAG stops: raise a normal exception
            raise ValueError(msg)

        logger.info(f"------ Pipeline {getattr(config, 'pipelinename', 'UNKNOWN')} for date {dateNow} ------")
        logger.info("Setting gcloud account and project configuration .....")

        # Set gcloud account and project
        set_account_cmd = ["gcloud", "config", "set", "account", account]
        set_project_cmd = ["gcloud", "config", "set", "project", project]

        subprocess.run(set_account_cmd, check=True, text=True, capture_output=True, timeout=30)
        subprocess.run(set_project_cmd, check=True, text=True, capture_output=True, timeout=30)

        logger.info("GCloud configuration set successfully .....")

        return {"account": account, "project": project}

    except subprocess.CalledProcessError as e:
        logger.error(f"GCloud command failed: {e.stderr}")
        raise

    except Exception as e:
        logger.error(f"Unexpected error during GCloud setup: {str(e)}")
        raise



# Use to create temporary table in BQ Based on YAML Content and SQL
# Data inserted will based on the content of SQL path in YML
@task
def createbqtemporaryTable(logger, ymlConfig, granularity_output, date_info):
    """
    Executes SQL query via BQ CLI and writes result to a temporary table.
    """

    try:
        project = ymlConfig.targetbqprojectID
        dataset = ymlConfig.targetbqdatasetID
        location = ymlConfig.targetbqLocation
        sql_path = ymlConfig.sqlPath

        temp_table = granularity_output["temp_table"]

        destination_table = f"{project}:{dataset}.{temp_table}"

        logger.info(f"Preparing BigQuery execution → {destination_table}")

        # Load SQL
        raw_query = sqlUtilities.load_sql_file(sql_path)

        # Replace parameters
        query = sqlUtilities.inject_sql_parameters(raw_query, ymlConfig, date_info)

        logger.info("SQL parameters injected successfully")

        logger.info(f"SQL parameters injected successfully - {query}")

        # Build CLI command
        cmd = [
            "bq",
            "query",
            "--use_legacy_sql=false",
            f"--location={location}",
            f"--destination_table={destination_table}",
            "--replace",
            query,
        ]

        logger.info("Executing BigQuery CLI query...")

        cliUtilities.run_bq_cli(cmd, logger)

        logger.info(f"Temporary table created successfully → {destination_table}")

        return {
            "tempTable": temp_table,
            "destinationTable": destination_table
        }

    except Exception as e:
        logger.error(f"BigQuery execution failed: {str(e)}")
        raise

@task
def fetchdistinctkpiIDs(logger, ymlConfig, createbqtemp):
    """
    Fetch distinct KPI IDs from temporary BigQuery table.
    """

    try:

        source_project = ymlConfig.targetbqprojectID
        dataset = ymlConfig.targetbqdatasetID
        temp_table = createbqtemp["tempTable"]

        table_ref = f"{source_project}.{dataset}.{temp_table}"

        logger.info(f"Fetching KPI IDs from {table_ref}")


        query = f"""
        SELECT DISTINCT ID
        FROM `{table_ref}`
        """

        cmd = [
        "/usr/bin/snap",
        "run",
        "google-cloud-sdk.bq",
        "query",
        "--nouse_legacy_sql",
        "--format=csv",
        "--quiet",
        query,
        ]
        
        # Run query
        csv_output = cliUtilities.run_bq_cli(cmd, logger)

        # Parse KPI IDs
        kpi_ids = validationUtilities.parse_kpi_ids(csv_output)

        if not kpi_ids:
            logger.error("No KPI IDs found in temp table. Halting process.")
            raise ValueError("No KPI IDs found in temp table.")

        logger.info(f"Fetched {len(kpi_ids)} KPI IDs")

        return {
            "kpi_ids": kpi_ids,
            "source_table": table_ref
        }

    except Exception as e:
        logger.error(f"KPI ID fetch failed: {str(e)}")
        raise

@task
def validatekpitoCloudsql(logger, ymlConfig, createbqtemp, fetchKPI):
    """
    Validate KPI IDs against CloudSQL before continuing pipeline.
    """

    try:

        kpi_ids = fetchKPI["kpi_ids"]

        mysql_table = ymlConfig.cloudsqlTable
        database = ymlConfig.cloudsqlDb

        project = ymlConfig.targetbqprojectID
        dataset = ymlConfig.targetbqdatasetID
        database_credential = ymlConfig.envPath
        temp_table = createbqtemp["tempTable"]

        logger.info(f"Validating {len(kpi_ids)} KPI IDs in CloudSQL")

        for kpi_id in kpi_ids:

            exists = validationUtilities.check_mysql_kpi_exists(
                kpi_id,
                mysql_table,
                database,
                database_credential,
                logger
            )

            if exists:

                logger.warning(
                    f"KPI {kpi_id} already exists in {mysql_table}. Halting insert."
                )

                cliUtilities.drop_bq_table(
                    project,
                    dataset,
                    temp_table,
                    logger
                )

                raise AirflowSkipException(f"Skipping Remaining Process. KPI {kpi_id} already exists in {mysql_table}")
            
                # return {
                #     "status": "stopped",
                #     "existing_kpi": kpi_id
                # }

        logger.info("All KPI IDs are new. Pipeline can continue.")

        return {
            "status": "validated",
            "kpi_count": len(kpi_ids)
        }

    except Exception as e:
        logger.error(f"KPI validation failed: {str(e)}")
        raise