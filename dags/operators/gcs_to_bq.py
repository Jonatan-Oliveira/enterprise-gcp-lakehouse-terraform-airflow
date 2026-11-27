"""
Operator customizado: carrega Parquet/JSON do GCS para BigQuery Bronze com suporte a MERGE/dedup.
Espelha GCSToBQOperator real de produção.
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


class GCSToBQOperator(BaseOperator):
    """Carrega arquivos Parquet/JSON do GCS para tabelas Bronze no BigQuery."""

    template_fields: Sequence[str] = ('source_objects',)

    def __init__(
        self,
        task_id: str,
        source_objects: str,
        dest_table: str,
        bucket: str = '',
        dest_project: str = '',
        dest_dataset: str = '',
        source_format: str = 'PARQUET',
        write_disposition: str = 'WRITE_APPEND',
        key_fields: list[str] | None = None,
        update_datetime_field: str | None = None,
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
        self.key_fields = key_fields or []
        self.update_datetime_field = update_datetime_field

    def execute(self, context: dict[str, Any]) -> str:
        return f'{self.dest_project}.{self.dest_dataset}.{self.dest_table}'
