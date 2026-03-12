from BQ_GCS_OKR.modules.utils import cliUtilities

def parse_kpi_ids(csv_output: str):
    """
    Extract KPI IDs from CSV output of BQ CLI.
    """

    lines = csv_output.strip().splitlines()

    if len(lines) <= 1:
        return []

    # Skip header
    return [line.strip() for line in lines[1:] if line.strip()]

def check_mysql_kpi_exists(kpi_id, table, database, env, logger):
    """
    Check if KPI ID already exists in CloudSQL.
    """

    logger.info(f"Checking KPI {kpi_id} in {database}.{table}")

    query = f"""
    USE {database};
    SELECT 1
    FROM `{table}`
    WHERE ID LIKE '{kpi_id}%'
    LIMIT 1;
    """

    result = cliUtilities.run_mysql_query(query, env, logger)

    if result:
        logger.warning(f"KPI {kpi_id} already exists")
        return True

    logger.info(f"KPI {kpi_id} not found")
    return False