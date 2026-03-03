import os
import yaml
from airflow.decorators import task, dag
import pendulum
from NAI_setup.macros.logger import setupLogger
from BQ_GCS_OKR.modules.configLoader import load_config
from BQ_GCS_OKR.modules.dateUtilities import weekrange_Get
from BQ_GCS_OKR.modules import gcpUtilities

# yamlFile = "config/mttr_wireless_percentile.yml" # Put your yml file name here (For default, code scans the yml on the same dir as the .py code)

#DAG START DATE
startDate=pendulum.datetime(2025, 11, 1, tz="Asia/Manila")

#Current Path of Code
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
yamlFile = os.path.join(BASE_DIR, "config/mttr_bb.yml")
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
    #Setup For My Own System Level Logger
    logger = setupLogger(currentPath, ymlConfig.pipelinename)

    fetchdateRange = weekrange_Get(logger)
    setGcloudProject = gcpUtilities.setgcpConfig(ymlConfig, logger)
    fetchdateRange >> setGcloudProject
#Main Code Driver to be run
mainCode()
