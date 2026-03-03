from airflow.decorators import task, dag
from datetime import datetime
import subprocess
import pandas as pd
import io
import os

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

        logger.info("gCloud configuration set successfully .....")

        return {"account": account, "project": project}

    except subprocess.CalledProcessError as e:
        logger.error(f"gCloud command failed: {e.stderr}")
        raise

    except Exception as e:
        logger.error(f"Unexpected error during gCloud setup: {str(e)}")
        raise