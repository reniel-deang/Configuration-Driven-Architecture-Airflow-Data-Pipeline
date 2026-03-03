# dateUtilities.py

from airflow.decorators import task
from airflow.operators.python import get_current_context
import pendulum

#Call this Function if you need to return YEAR and Month for Date
#Function responsible for returning current month - 1 for retrieving data in BQ
@task
def yearmonth_Get(logger):
    now = pendulum.now("Asia/Manila")

    # Always process the latest completed month
    target_month = now.subtract(months=1).start_of("month")

    if target_month >= now.start_of("month"):
        raise ValueError("Blocked: Attempt to process current/future month")

    year = target_month.year
    month = target_month.format("MMM")
    logger.info(f"Processing - Previous month: {type(month)}, Year: {type(year)}")
    return {"year": year, "month": month}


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