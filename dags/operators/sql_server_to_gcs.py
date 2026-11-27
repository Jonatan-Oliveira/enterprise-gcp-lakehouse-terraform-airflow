"""
Operator customizado: extrai tabela do SQL Server em chunks (Parquet) e grava no GCS.
Espelha SQLServerToGCSOperator real de produção.
"""
from __future__ import annotations

from typing import Any, Sequence

try:
    from airflow.models import BaseOperator
except ImportError:
    class BaseOperator:  # type: ignore
        template_fields: Sequence[str] = ()

        def __init__(self, task_id: str, **kwargs: Any) -> None:
            self.task_id = task_id


class SQLServerToGCSOperator(BaseOperator):
    """Extrai dados de SQL Server em chunks e grava em Parquet no GCS."""

    template_fields: Sequence[str] = ('sql', 'dest_gcs_object')

    def __init__(
        self,
        task_id: str,
        dest_gcs_object: str,
        sql: str,
        mssql_conn_id: str = 'mssql_default',
        dest_gcs_bucket: str = '',
        chunk_size: int = 50_000,
        order_by_clause: str | None = None,
        delete_existing_objects: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(task_id=task_id, **kwargs)
        self.mssql_conn_id = mssql_conn_id
        self.dest_gcs_bucket = dest_gcs_bucket
        self.dest_gcs_object = dest_gcs_object
        self.sql = sql
        self.chunk_size = chunk_size
        self.order_by_clause = order_by_clause
        self.delete_existing_objects = delete_existing_objects

    def build_gcs_uri(self) -> str:
        return f'gs://{self.dest_gcs_bucket}/{self.dest_gcs_object.lstrip("/")}'

    def execute(self, context: dict[str, Any]) -> dict[str, Any]:
        return {
            'conn_id': self.mssql_conn_id,
            'gcs_uri': self.build_gcs_uri(),
            'chunk_size': self.chunk_size,
            'status': 'extracted',
        }
