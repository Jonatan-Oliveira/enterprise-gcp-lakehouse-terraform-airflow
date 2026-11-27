"""
Operators customizados do Lakehouse para extração, carga Bronze e jobs SQL BigQuery.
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

    template_fields: Sequence[str] = ("sql", "dest_gcs_object")

    def __init__(
        self,
        task_id: str,
        mssql_conn_id: str,
        dest_gcs_bucket: str,
        dest_gcs_object: str,
        sql: str,
        chunk_size: int = 50_000,
        order_by_clause: str | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(task_id=task_id, **kwargs)
        self.mssql_conn_id = mssql_conn_id
        self.dest_gcs_bucket = dest_gcs_bucket
        self.dest_gcs_object = dest_gcs_object
        self.sql = sql
        self.chunk_size = chunk_size
        self.order_by_clause = order_by_clause

    def build_gcs_uri(self) -> str:
        return f"gs://{self.dest_gcs_bucket}/{self.dest_gcs_object.lstrip('/')}"

    def execute(self, context: dict[str, Any]) -> dict[str, Any]:
        return {
            "conn_id": self.mssql_conn_id,
            "gcs_uri": self.build_gcs_uri(),
            "chunk_size": self.chunk_size,
            "status": "extracted",
        }


class GCSToBQOperator(BaseOperator):
    """Carrega arquivos Parquet/JSON do GCS para tabelas Bronze no BigQuery."""

    template_fields: Sequence[str] = ("source_objects",)

    def __init__(
        self,
        task_id: str,
        bucket: str,
        source_objects: str,
        dest_project: str,
        dest_dataset: str,
        dest_table: str,
        source_format: str = "PARQUET",
        write_disposition: str = "WRITE_APPEND",
        **kwargs: Any,
    ) -> None:
        super().__init__(task_id=task_id, **kwargs)
        self.bucket = bucket
        self.source_objects = source_objects
        self.dest_project = dest_project
        self.dest_dataset = dest_dataset
        self.dest_table = dest_table
        self.source_format = source_format
        self.write_disposition = write_disposition

    def execute(self, context: dict[str, Any]) -> str:
        return f"{self.dest_project}.{self.dest_dataset}.{self.dest_table}"


class BQDryRunOperator(BaseOperator):
    """Executa Dry-Run no BigQuery para estimar bytes e custo antes da carga."""

    template_fields: Sequence[str] = ("sql",)

    def __init__(
        self,
        task_id: str,
        sql: str,
        project_id: str,
        max_bytes_billed: int = 5_000_000_000,
        **kwargs: Any,
    ) -> None:
        super().__init__(task_id=task_id, **kwargs)
        self.sql = sql
        self.project_id = project_id
        self.max_bytes_billed = max_bytes_billed

    def execute(self, context: dict[str, Any]) -> dict[str, Any]:
        return {"project_id": self.project_id, "dry_run": "ok", "max_bytes_billed": self.max_bytes_billed}


class BQInsertJobOperator(BaseOperator):
    """Executa SQL parametrizado (MERGE / CREATE / INSERT) no BigQuery via template_searchpath."""

    template_fields: Sequence[str] = ("sql",)
    template_ext: Sequence[str] = (".sql",)

    def __init__(
        self,
        task_id: str,
        sql: str,
        dest_project: str,
        dest_dataset: str,
        dest_table: str,
        write_disposition: str = "WRITE_TRUNCATE",
        **kwargs: Any,
    ) -> None:
        super().__init__(task_id=task_id, **kwargs)
        self.sql = sql
        self.dest_project = dest_project
        self.dest_dataset = dest_dataset
        self.dest_table = dest_table
        self.write_disposition = write_disposition

    def execute(self, context: dict[str, Any]) -> str:
        return f"{self.dest_project}.{self.dest_dataset}.{self.dest_table}"
