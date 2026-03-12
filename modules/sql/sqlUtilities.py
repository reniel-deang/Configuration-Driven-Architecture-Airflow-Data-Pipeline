from pathlib import Path
import subprocess

def load_sql_file(sql_path: str) -> str:
    sql_file = Path(sql_path)

    if not sql_file.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_path}")

    
    return sql_file.read_text()


def inject_sql_parameters(sql_query: str, ymlConfig, date_info: dict) -> str:
    """
    Replace SQL placeholders using YAML config and date_info values.
    """

    replacements = {
        "${PROJECT_ID}": ymlConfig.bqprojectID,
        "${DATASET_ID}": ymlConfig.bqdatasetID,
        "${TABLE}": ymlConfig.bqtableName,
        "$YEARVALUE": str(date_info.get("year")),
        "${MONTHVALUE}": str(date_info.get("month")).upper(),
    }

    for key, value in replacements.items():
        sql_query = sql_query.replace(key, value)

    return sql_query


