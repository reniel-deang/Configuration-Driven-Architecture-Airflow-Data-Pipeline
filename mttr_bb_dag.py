import os
from airflow.decorators import dag
import pendulum

# Custom Imports
from NAI_setup.macros.logger import setupLogger
from BQ_GCS_OKR.modules.utils.configLoader import load_config
from BQ_GCS_OKR.modules.utils.dateUtilities import yearmonth_Get, weekrange_Get
from BQ_GCS_OKR.modules.gcp import gcpUtilities
from BQ_GCS_OKR.modules.validations import granularityChecker

yamlfilePath = "config/mttr_bb.yml" # Put your yml file name here (For default, code scans the yml on the same dir as the .py code)

#DAG START DATE
startDate=pendulum.datetime(2026, 3, 1, tz="Asia/Manila")

#Current Path of Code
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
yamlFile = os.path.join(BASE_DIR, yamlfilePath)
currentPath = BASE_DIR

#Load the Config Folder For Essential Details Including Default Dag Properties And Paths
ymlConfig = load_config(
    yamlFile,
    defaults={
        "dag_schedule": None,
        "bqLocation": "US",
        "default_args": {
            "owner": "NEI",
            "depends_on_past": False,
        },
        "tags": [],
    }
)
@dag(
    dag_id=ymlConfig.dag_name,
    description=ymlConfig.dag_description,
    schedule=ymlConfig.dag_schedule,
    start_date=startDate,
    catchup=False,
    max_active_runs=1,
    default_args=ymlConfig.default_args,
    tags=ymlConfig.tags,
)
def mainCode():
    #Setup For Own System Level Logger
    #Required for Using Custom Modules
    logger = setupLogger(currentPath, ymlConfig.pipelinename)

    #Sets GCS Project and Account (Make sure yml is formatted properly)
    #Required 2 arguments , the ymlConfig and logger, returns the project id and user
    setGcloudProject = gcpUtilities.setgcpConfig(ymlConfig, logger)
    fetchdateRange = yearmonth_Get(logger, "dict_upper", 2)

    # Builds TEMP_TABLE, GCS_FILE, and MYSQL_TABLE dynamically based on granularity (monthly|weekly|daily).
    temporary = granularityChecker.granularityChecker(
    logger=logger,
    ymlConfig=ymlConfig,
    date_info=fetchdateRange,
    granularity="monthly",
)
    createbqtemp = gcpUtilities.createbqtemporaryTable(logger, ymlConfig, temporary, fetchdateRange)

    fetchKPI = gcpUtilities.fetchdistinctkpiIDs(logger, ymlConfig, createbqtemp)

    validateKPI = gcpUtilities.validatekpitoCloudsql(logger, ymlConfig, createbqtemp, fetchKPI)

    exampleNextRUn = weekrange_Get(logger)
    
    setGcloudProject >> fetchdateRange >> temporary >> createbqtemp >> fetchKPI >> validateKPI >> exampleNextRUn

#Main Code Driver to be run
mainCode()
