"""
TaskGroup Gold: materialização de fatos e dimensões (Silver -> Gold) com BQInsertJobOperator.
Padrão real: create_task_group() -> @task_group def _group(), WRITE_TRUNCATE para todos.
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

GOLD_CONFIG = [
    {
        'table_name': 'fato_pedido',
        'sql': 'fato_pedido.sql',
    },
    {
        'table_name': 'dim_cliente',
        'sql': 'dim_cliente.sql',
    },
    {
        'table_name': 'dim_produto',
        'sql': 'dim_produto.sql',
    },
]


def create_task_group():
    current_params = {
        'project': pp.BQ_PROJECT,
        'bronze': pp.BQ_BRONZE,
        'silver': pp.BQ_SILVER,
        'gold': pp.BQ_GOLD,
    }

    @task_group(group_id=TASK_GROUP_ID, default_args=default_task_group_args)
    def _group():
        for c in GOLD_CONFIG:
            table_name = c['table_name']
            BQInsertJobOperator(
                task_id=f'{table_name}_write_truncate',
                params=current_params,
                configuration={
                    'query': {
                        'query': c['sql'],
                        'useLegacySql': False,
                        'destinationTable': {
                            'projectId': pp.BQ_PROJECT,
                            'datasetId': pp.BQ_GOLD,
                            'tableId': table_name,
                        },
                        'writeDisposition': 'WRITE_TRUNCATE',
                    },
                },
            )

    return _group()
