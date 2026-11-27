"""
Utilitários padronizados para DAGs, TaskGroups e caminhos no Data Lake NovaDist.
Espelha o padrão real de produção:
  - task_group: decorator customizado com TaskGroup do Airflow
  - default_dag_id / default_task_group_id: derivam nome do arquivo
  - schedule_interval: retorna None fora de produção (gate)
  - get_lake_object_path: gera caminho Landing padronizado
"""
import functools
import os
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
import pendulum

import config.project_params as pp


def default_task_group_id(file_path):
    file_name = file_path.split('/')[-1].split('\\')[-1].split('.')[0]
    group_id_list = ['bronze_gcs', 'bronze_bq', 'bronze', 'silver', 'gold']
    for group_id in group_id_list:
        if group_id in file_name:
            return group_id
    return file_name


def default_dag_id(file_path):
    file_name = file_path.split('/')[-1].split('\\')[-1].split('.')[0]
    return file_name


def task_group(group_id, default_args):
    def decorator_task_group(func):
        @functools.wraps(func)
        def wrapper_task_group(*args, **kwargs):
            with TaskGroup(
                group_id=group_id,
                default_args=default_args,
            ) as tg:
                func(*args, **kwargs)
            return tg
        return wrapper_task_group
    return decorator_task_group


def get_lake_object_path(empresa, origem_dados, nome_objeto, tipo_extracao='', tipo_arquivo=''):
    path_last_part = f'{tipo_extracao}.{tipo_arquivo}' if tipo_extracao != '' or tipo_arquivo != '' else ''
    object_path = (
        f'{empresa}/{origem_dados}/{nome_objeto}/'
        '{{ data_interval_end.strftime("%Y/%m/%d") }}/'
        f'{path_last_part}'
    )
    return object_path


def schedule_interval(interval):
    """Fora de produção a DAG não tem agenda para evitar execuções acidentais."""
    if not pp.IS_LIVE_PRODUCTION:
        return None
    return interval


def int_variable(nome, default):
    """Variable inteira lida no PARSE da DAG com fallback seguro."""
    try:
        return int(Variable.get(nome, default_var=default))
    except (ValueError, TypeError):
        return default
