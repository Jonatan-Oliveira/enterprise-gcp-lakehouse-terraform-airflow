"""
DAG de Orquestração Medalhão Multi-Tenant (Bronze -> Silver -> Gold).
Demonstra uso de TaskGroups dinâmicos por filial/tenant e governança de execução.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from dags.operators.custom_extractors import SQLServerToGCSOperator, RestApiToGCSOperator

# Configuração de Tenants (Multi-Tenant B2B fictício)
TENANTS = [
    {"id": 1, "nome": "filial_sul", "conn_id": "mssql_filial_sul"},
    {"id": 2, "nome": "filial_sudeste", "conn_id": "mssql_filial_sudeste"},
    {"id": 3, "nome": "filial_nordeste", "conn_id": "mssql_filial_nordeste"},
]

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"

DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def load_sql(relative_path: str) -> str:
    """Carrega query SQL versionada do diretório dags/sql."""
    return (SQL_DIR / relative_path).read_text(encoding="utf-8")


try:
    from airflow import DAG
    from airflow.operators.empty import EmptyOperator
    from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
    from airflow.utils.task_group import TaskGroup

    with DAG(
        dag_id="medallion_pedidos_multitenant",
        description="Pipeline Medalhão Multi-Tenant (Landing GCS -> Bronze -> Silver -> Gold)",
        default_args=DEFAULT_ARGS,
        start_date=datetime(2025, 1, 1),
        schedule="0 5 * * *",
        catchup=False,
        max_active_runs=1,
        tags=["lakehouse", "medallion", "bigquery", "multitenant"],
    ) as dag:
        inicio = EmptyOperator(task_id="inicio")
        fim = EmptyOperator(task_id="fim")

        with TaskGroup(group_id="extracao_landing_gcs") as tg_extracao:
            for tenant in TENANTS:
                SQLServerToGCSOperator(
                    task_id=f"extrair_pedidos_{tenant['nome']}",
                    mssql_conn_id=tenant["conn_id"],
                    sql_query=f"SELECT * FROM dbo.pedidos WHERE dt_emissao >= DATEADD(day, -7, GETDATE())",
                    bucket_name="{{ var.value.landing_bucket }}",
                    gcs_object_path=f"erp/pedidos/{tenant['nome']}",
                )

            RestApiToGCSOperator(
                task_id="extrair_crm_oportunidades",
                http_conn_id="crm_rest_api",
                endpoint="/v1/oportunidades",
                bucket_name="{{ var.value.landing_bucket }}",
                gcs_object_path="crm/oportunidades",
            )

        silver_pedidos = BigQueryInsertJobOperator(
            task_id="silver_merge_pedidos",
            configuration={
                "query": {
                    "query": load_sql("silver/merge_pedidos.sql"),
                    "useLegacySql": False,
                }
            },
            params={"project_id": "{{ var.value.gcp_project_id }}"},
        )

        gold_fato_pedido = BigQueryInsertJobOperator(
            task_id="gold_merge_fato_pedido",
            configuration={
                "query": {
                    "query": load_sql("gold/merge_fato_pedido.sql"),
                    "useLegacySql": False,
                }
            },
            params={"project_id": "{{ var.value.gcp_project_id }}"},
        )

        inicio >> tg_extracao >> silver_pedidos >> gold_fato_pedido >> fim

except ImportError:
    dag = None
