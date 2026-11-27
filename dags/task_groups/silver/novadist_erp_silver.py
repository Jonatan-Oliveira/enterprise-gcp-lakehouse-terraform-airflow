"""
TaskGroup Silver: transformação SQL idempotente (Bronze -> Silver) com BQInsertJobOperator.
Padrão real: create_task_group() -> @task_group def _group(), sem BQDryRunOperator.
"""
from datetime import timedelta
from operators.bq_insert_job import BQInsertJobOperator
import config.project_params as pp
from utils.dag import default_task_group_id, task_group

TASK_GROUP_ID = default_task_group_id(__file__)

default_task_group_args = {
    'retries': pp.RETRY,
    'retry_delay': timedelta(minutes=pp.TIME_TRY),
    'retry_exponential_backoff': True,
    'gcp_conn_id': 'google_cloud_default',
}

SILVER_CONFIG = [
    {
        'table_name': 'novadist_erp_pedidos',
        'sql': 'novadist_erp_pedidos.sql',
        'writeDisposition': 'WRITE_APPEND',
    },
    {
        'table_name': 'novadist_erp_clientes',
        'sql': 'novadist_erp_clientes.sql',
        'writeDisposition': 'WRITE_TRUNCATE',
    },
    {
        'table_name': 'novadist_erp_produtos',
        'sql': 'novadist_erp_produtos.sql',
        'writeDisposition': 'WRITE_TRUNCATE',
    },
]


def create_task_group(load_type_additional: bool = False):
    current_params = {
        'project': pp.BQ_PROJECT,
        'bronze': pp.BQ_BRONZE,
        'silver': pp.BQ_SILVER,
    }

    @task_group(group_id=TASK_GROUP_ID, default_args=default_task_group_args)
    def _group():
        for c in SILVER_CONFIG:
            table_name = c['table_name']
            BQInsertJobOperator(
                task_id=f'{table_name}_write',
                params=current_params,
                configuration={
                    'query': {
                        'query': c['sql'],
                        'useLegacySql': False,
                        'destinationTable': {
                            'projectId': pp.BQ_PROJECT,
                            'datasetId': pp.BQ_SILVER,
                            'tableId': table_name,
                        },
                        'writeDisposition': c['writeDisposition'],
                    },
                },
            )

    return _group()
