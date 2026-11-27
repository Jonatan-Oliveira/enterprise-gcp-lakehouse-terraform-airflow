"""
DAG principal do pipeline ERP Vendas NovaDist (Bronze -> Silver -> Gold).
Padrão @dag com template_searchpath e TaskGroups modulares por camada.
"""
from datetime import datetime, timedelta
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
import task_groups.bronze.novadist_erp_bronze as novadist_erp_bronze
import task_groups.silver.novadist_erp_silver as novadist_erp_silver
import task_groups.gold.novadist_erp_gold as novadist_erp_gold
from airflow.decorators import dag
import config.project_params as pp
from utils.dag import default_dag_id, schedule_interval
from utils.email import custom_failure_alert
import os

CURRENT_DIR = os.path.dirname(os.path.realpath(__file__))
DAG_ID = default_dag_id(__file__)

default_args = {
    'owner': 'Data Platform Team',
    'email_on_failure': False,
    'on_failure_callback': lambda context: custom_failure_alert(context, pp.EMAIL_RECIPIENT_LIST),
    'email_on_retry': False,
    'email': pp.EMAIL_RECIPIENT_LIST,
    'retries': pp.RETRY,
    'retry_delay': timedelta(minutes=pp.TIME_TRY),
    'retry_exponential_backoff': True,
}

@dag(
    dag_id=DAG_ID,
    schedule_interval=schedule_interval("5 0 * * *"),
    start_date=datetime(2025, 1, 1, tzinfo=pp.local_tz),
    tags=["novadist-lake", "bronze", "silver", "gold"],
    default_args=default_args,
    catchup=False,
    max_active_runs=pp.max_runs,
    template_searchpath=[
        f'{CURRENT_DIR}/task_groups/bronze/sql/',
        f'{CURRENT_DIR}/task_groups/silver/sql/',
        f'{CURRENT_DIR}/task_groups/gold/sql/',
    ],
)
def dag():
    load_type_additional = False
    bronze = novadist_erp_bronze.create_task_group(load_type_additional)
    silver = novadist_erp_silver.create_task_group()
    gold = novadist_erp_gold.create_task_group()

    start = EmptyOperator(task_id='start')
    end = EmptyOperator(
        task_id='end',
        trigger_rule=TriggerRule.NONE_FAILED,
    )

    start >> bronze >> silver >> gold >> end

dag = dag()
