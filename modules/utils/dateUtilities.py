# dateUtilities.py
from typing import Optional
from airflow.decorators import task
from airflow.operators.python import get_current_context
import pendulum

# #Call this Function if you need to return YEAR and Month for Date
# #Function responsible for returning current month - 1 for retrieving data in BQ
# @task
# def yearmonth_Get(logger, months: Optional[int] = None):
#     if months is None:
#         months = 1

#     now = pendulum.now("Asia/Manila")

#     # Always process the latest completed month
#     target_month = now.subtract(months=months).start_of("month")

#     if target_month >= now.start_of("month"):
#         raise ValueError("Blocked: Attempt to process current/future month")

#     year = target_month.year
#     month = target_month.format("MMM")
#     logger.info(f"Processing - Previous month: {type(month)}, Year: {type(year)}")
#     return {"year": year, "month": month}


#Call this Function if you need to return Past Week Range
#Function responsible for returning current week range - 1 for retrieving data in BQ
@task
def weekrange_Get(logger):
    now = pendulum.now("Asia/Manila").start_of("day")

    # Get the Monday of the current week
    current_monday = now.start_of("week")

    # Always process the previous completed week
    last_monday = current_monday.subtract(weeks=1)
    last_friday = last_monday.add(days=6)

    # Safety check: block if somehow returning future dates
    if last_friday >= now:
        raise ValueError("Blocked: Attempt to process current/future week")

    logger.info(
        f"Processing - Last completed workweek: "
        f"{last_monday.to_date_string()} to {last_friday.to_date_string()}"
    )

    return {
        "start_date": last_monday.to_date_string(),
        "end_date": last_friday.to_date_string(),
    }

@task
def dailydate_Get(logger):
    pass


#Call this Function if you need to return YEAR and Month for Date
#Function responsible for returning current month - 1 for retrieving data in BQ
@task
def yearmonth_Get(
    logger,
    format_type: str = "dict_upper",
    months: Optional[int] = 1,
):
    """
    Returns different month formats based on format_type.

    Default return (if format_type not provided):
        ("YYYY","MM")

    format_type options:
        year_month_tuple -> ("2026","02")
        yyyymm           -> 202602
        date_start       -> "2026-02-01"
        dict_upper       -> {"year": 2026, "month": "FEB"}
        dict_lower       -> {"year": 2026, "month": "Feb"}
    """

    now = pendulum.now("Asia/Manila")

    target_month = now.subtract(months=months).start_of("month")

    if target_month >= now.start_of("month"):
        raise ValueError("Blocked: Attempt to process current/future month")

    # reusable components
    year = target_month.format("YYYY")
    month_num = target_month.format("MM")
    month_name = target_month.format("MMM")
    start_date = target_month.format("YYYY-MM-DD")

    formats = {
        "year_month_tuple": (year, month_num),
        "yyyymm": int(f"{year}{month_num}"),
        "date_start": start_date,
        "dict_upper": {
            "year": int(year),
            "month": month_name.upper(),
        },
        "dict_lower": {
            "year": int(year),
            "month": month_name,
        },
    }

    if format_type not in formats:
        raise ValueError(
            f"Invalid format_type: {format_type}. "
            f"Valid options: {list(formats.keys())}"
        )

    result = formats[format_type]

    logger.info(f"Resolved date ({format_type}) → {result}")

    return result