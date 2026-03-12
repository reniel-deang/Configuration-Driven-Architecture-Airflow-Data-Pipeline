from typing import Dict
from airflow.decorators import task


@task
def granularityChecker(
    logger,
    ymlConfig: Dict,
    date_info: Dict,
    granularity: str,
) -> Dict:
    """
    Builds TEMP_TABLE, GCS_FILE, and MYSQL_TABLE dynamically
    based on granularity (monthly|weekly|daily).

    Returns:
        {
            "temp_table": str,
            "gcs_file": str,
            "mysql_table": str
        }
    """

    table = ymlConfig.bqtableName

    granularity = granularity.lower()

    if granularity == "monthly":
        year = date_info["year"]
        month = date_info["month"]

        suffix = f"{year}{month}"
        mysql_table = "OKRstagingv2"

    elif granularity == "weekly":
        start_date = date_info["start_date"]
        end_date = date_info["end_date"]

        suffix = f"{start_date}-{end_date}"
        mysql_table = "okrstaging_weekly"

    elif granularity == "daily":
        start_date = date_info["start_date"]

        suffix = start_date
        mysql_table = "okrstaging_daily"

    else:
        raise ValueError(
            f"Invalid granularity: {granularity}. Use monthly|weekly|daily."
        )

    temp_table = f"temp_{table}_{suffix}"
    gcs_file = f"{table}_{suffix}.csv"

    logger.info(
        f"Granularity: {granularity} | "
        f"Temp Table: {temp_table} | "
        f"GCS File: {gcs_file} | "
        f"MySQL Table: {mysql_table}"
    )

    return {
        "temp_table": temp_table,
        "gcs_file": gcs_file,
        "mysql_table": mysql_table,
    }

    