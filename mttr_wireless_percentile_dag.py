import os
import yaml
from airflow.decorators import task, dag
import pendulum

# Name and YAML File of Pipeline
pipelineName = "MTTR_WIRELESS_PERCENTILE"
yamlFile = "config/mttr_wireless_percentile.yml" # Put your yml file name here (For default, code scans the yml on the same dir as the .py code)

#DAG START DATE
startDate=pendulum.datetime(2025, 11, 1, tz="Asia/Manila")

#Current Path of Code
currentPath=os.path.dirname(os.path.abspath(__file__))

# #Setup For My Own System Level Logger
# logger = setupLogger(currentPath, pipelineName)

#Load YAML
ymlConfig=os.path.join(currentPath, yamlFile)

try:
    with open(ymlConfig, 'r') as file:
        config=yaml.safe_load(file)

except FileNotFoundError:
    #Default config to load if not detected the yaml
    config={
        # You can config here (optional) for instances that yml cant open or scanned

        'dag_name': 'MTTR_WIRELESS_PERCENTILE', 
        'dag_description': '',
        'dag_schedule': '', ## 15 of the month
    }

#Retrieve DAG Configs from YAML
dagName=config.get('dag_name')
dagDescription=config.get('dag_description')
dagSchedule=config.get('dag_schedule')

#Retrieve necessary values for bq login
bqprojectID = config.get('bqprojectID')

#Setting Attribute Values
#Add defaults here if you want default value
attributeValues={
    'gcsprojectID': config.get('gcsprojectID'),
    'mysqlconnKey': config.get('mysqlconnKey'),
    'bqprojectID': config.get('bqprojectID'),
    'bqdatasetID': config.get('bqdatasetID'),
    'bqtableName': config.get('bqtableName'),
    'bqLocation': config.get('bqLocation'),
    'sqlPath': config.get('sqlPath'),
    'cloudsqlInstance': config.get('cloudsqlInstance'),
    'cloudsqlDb': config.get('cloudsqlDb'),
    'cloudsqlTable': config.get('cloudsqlTable'),
    'gcsbucketPath': config.get('gcsbucketPath'),
    'pipelineName': pipelineName,
    'currentPath' : currentPath,
}
default_args = dict(
    owner='NAI',
    depends_on_past=False
)
@dag(
    dag_id=dagName,
    description=dagDescription,
    schedule=dagSchedule,
    start_date=startDate,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=['niel', 'eagleEye', 'BQ', 'GCS', 'OKR', 'MTTRWIRELESSPERCENTILE', 'Monthly'],
)
def mainCode():
    pass

#Main Code Driver to be run
mainCode()
