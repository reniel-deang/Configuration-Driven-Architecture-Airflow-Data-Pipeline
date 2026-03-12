import subprocess
import os

# Custom Imports

from BQ_GCS_OKR.modules.utils import envLoader

def run_bq_cli(command: list, logger):
    """
    Generic BigQuery CLI executor.
    """

    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=True
        )

        logger.info(result.stdout)
        return result.stdout

    except subprocess.CalledProcessError as e:
        logger.error(f"Command Failed : {e.stderr}")
        raise


    

def run_bq_query(query: str, logger):
    """
    Execute a BigQuery query using CLI and return stdout.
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

    try:
        result = subprocess.run(
            cmd,
            check=True,
            capture_output=True,
            text=True,
            timeout=300
        )

        logger.info("BQ query executed successfully")
        return result.stdout

    except subprocess.CalledProcessError as e:
        logger.error(f"BQ CLI failed: {e.stderr}")
        raise


def drop_bq_table(project, dataset, table, logger):
    """
    Drop BigQuery table using CLI.
    """

    table_ref = f"{project}:{dataset}.{table}"

    cmd = [
        "/usr/bin/snap",
        "run",
        "google-cloud-sdk.bq",
        "rm",
        "-f",
        "-t",
        table_ref
    ]

    try:
        subprocess.run(cmd, check=True, capture_output=True, text=True)
        logger.info(f"Dropped temp table {table_ref}")

    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to drop temp table: {e.stderr}")
        raise


def run_mysql_query(query: str, env_path: str, logger):
    """
    Execute MySQL query using credentials loaded into environment variables.
    """

    try:

        # Load env file into environment variables
        envLoader.load_env_to_os(env_path)

        cmd = [
            "mysql",
            "-h", os.getenv("MYSQL_HOST"),
            "-P", os.getenv("MYSQL_PORT"),
            "-u", os.getenv("MYSQL_USER"),
            f"-p{os.getenv('MYSQL_PASSWORD')}",
            "-N",
            "-e",
            query
        ]

        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            check=True
        )

        logger.info("MySQL query executed successfully")

        return result.stdout.strip()

    except subprocess.CalledProcessError as e:
        logger.error(f"MySQL command failed: {e.stderr}")
        raise

    except Exception as e:
        logger.error(f"MySQL execution error: {str(e)}")
        raise