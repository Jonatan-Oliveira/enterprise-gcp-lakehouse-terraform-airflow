"""
TaskGroup Bronze: extração incremental do ERP SQL Server NovaDist -> GCS (Parquet) -> BigQuery Bronze.
Espelha o padrão real de produção com task_geral() + @task_group encapsulador.
"""
from datetime import timedelta
from operators.sql_server_to_gcs import SQLServerToGCSOperator
from operators.gcs_to_bq import GCSToBQOperator
import config.project_params as pp
from utils.dag import default_task_group_id, task_group, get_lake_object_path
from airflow.models import Variable
import os

TASK_GROUP_ID = default_task_group_id(__file__)

default_task_group_args = {
    'dest_gcs_bucket': pp.GCS_BUCKET,
    'mssql_conn_id': 'mssql_novadist_erp',
    'gcp_conn_id': 'google_cloud_default',
    'bucket': pp.GCS_BUCKET,
    'dest_project': pp.BQ_PROJECT,
    'dest_dataset': pp.BQ_BRONZE,
    'trigger_rule': 'none_failed',
    'params': {
        'project': pp.BQ_PROJECT,
        'bronze': pp.BQ_BRONZE,
    },
}


def task_geral(load_type_additional):
    """
    Monta as tasks de extração Bronze para cada tabela do ERP NovaDist.
    Padrão: SQLServerToGCS -> GCSToBQ por objeto, chained com >>.
    """
    num_dias = int(Variable.get('novadist_erp_dias_insercao', default_var=7))

    if load_type_additional:
        dia_inicio = ('{{ data_interval_end.in_timezone("America/Sao_Paulo")'
                      '.subtract(days=1).strftime("%Y-%m-%d 00:00:00") }}')
        dia_fim = '{{ data_interval_end.in_timezone("America/Sao_Paulo").strftime("%Y-%m-%d 23:59:59") }}'
    else:
        dia_inicio = (f'{{{{ data_interval_end.in_timezone("America/Sao_Paulo")'
                      f'.subtract(days={num_dias}).strftime("%Y-%m-%d 00:00:00") }}}}')
        dia_fim = '{{ data_interval_end.in_timezone("America/Sao_Paulo").strftime("%Y-%m-%d 23:59:59") }}'

    tempo_base = int(Variable.get('novadist_erp_minutos_extracao_por_dia', default_var=10))
    base_execution_timeout = timedelta(minutes=num_dias * tempo_base)

    # ------------------------------------------------------------------ pedidos
    object_name = 'pedidos'
    object_path = get_lake_object_path(
        empresa='novadist',
        origem_dados='erp_vendas',
        nome_objeto=object_name,
        tipo_extracao='incremental',
        tipo_arquivo='parquet',
    )

    novadist_erp_pedidos_to_gcs = SQLServerToGCSOperator(
        task_id=f'novadist_erp_{object_name}_to_gcs',
        dest_gcs_object=object_path,
        sql=(
            f"SELECT * FROM dbo.pedidos "
            f"WHERE CAST(dt_atualizacao AS DATE) BETWEEN '{dia_inicio}' AND '{dia_fim}'"
        ),
        order_by_clause='id_pedido',
        chunk_size=pp.CHUNK_SIZE,
        execution_timeout=base_execution_timeout,
    )

    novadist_erp_pedidos_to_bq = GCSToBQOperator(
        task_id=f'novadist_erp_{object_name}_to_bq',
        source_objects=os.path.dirname(object_path) + '/*',
        write_disposition='WRITE_APPEND',
        source_format='PARQUET',
        dest_table=f'novadist_erp_{object_name}',
        key_fields=['id_pedido'],
        update_datetime_field='dt_atualizacao',
    )

    novadist_erp_pedidos_to_gcs >> novadist_erp_pedidos_to_bq

    # ------------------------------------------------------------------ clientes
    object_name = 'clientes'
    object_path = get_lake_object_path(
        empresa='novadist',
        origem_dados='erp_vendas',
        nome_objeto=object_name,
        tipo_extracao='full',
        tipo_arquivo='parquet',
    )

    novadist_erp_clientes_to_gcs = SQLServerToGCSOperator(
        task_id=f'novadist_erp_{object_name}_to_gcs',
        dest_gcs_object=object_path,
        sql='SELECT * FROM dbo.clientes',
        order_by_clause='id_cliente',
        chunk_size=pp.CHUNK_SIZE,
        execution_timeout=base_execution_timeout,
    )

    novadist_erp_clientes_to_bq = GCSToBQOperator(
        task_id=f'novadist_erp_{object_name}_to_bq',
        source_objects=os.path.dirname(object_path) + '/*',
        write_disposition='WRITE_APPEND',
        source_format='PARQUET',
        dest_table=f'novadist_erp_{object_name}',
        key_fields=['id_cliente'],
        update_datetime_field='dt_atualizacao',
    )

    novadist_erp_clientes_to_gcs >> novadist_erp_clientes_to_bq

    # ------------------------------------------------------------------ produtos
    object_name = 'produtos'
    object_path = get_lake_object_path(
        empresa='novadist',
        origem_dados='erp_vendas',
        nome_objeto=object_name,
        tipo_extracao='full',
        tipo_arquivo='parquet',
    )

    novadist_erp_produtos_to_gcs = SQLServerToGCSOperator(
        task_id=f'novadist_erp_{object_name}_to_gcs',
        dest_gcs_object=object_path,
        sql=(
            f"SELECT * FROM dbo.produtos "
            f"WHERE CAST(dt_atualizacao AS DATE) BETWEEN '{dia_inicio}' AND '{dia_fim}'"
        ),
        order_by_clause='id_produto',
        chunk_size=pp.CHUNK_SIZE,
        execution_timeout=base_execution_timeout,
    )

    novadist_erp_produtos_to_bq = GCSToBQOperator(
        task_id=f'novadist_erp_{object_name}_to_bq',
        source_objects=os.path.dirname(object_path) + '/*',
        write_disposition='WRITE_APPEND',
        source_format='PARQUET',
        dest_table=f'novadist_erp_{object_name}',
        key_fields=['id_produto'],
        update_datetime_field='dt_atualizacao',
    )

    novadist_erp_produtos_to_gcs >> novadist_erp_produtos_to_bq


@task_group(group_id=TASK_GROUP_ID, default_args=default_task_group_args)
def create_task_group(load_type_additional: bool = False):
    task_geral(load_type_additional)
