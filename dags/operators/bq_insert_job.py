"""
Operator customizado: executa jobs SQL parametrizados (MERGE/INSERT/TRUNCATE) no BigQuery.
Espelha BQInsertJobOperator real de produção com suporte a configuration dict completo.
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


class BQInsertJobOperator(BaseOperator):
    """
    Executa um job SQL no BigQuery via configuration dict (padrão REST API).
    Aceita `configuration` completo (igual ao real) ou parâmetros simplificados.
    """

    template_fields: Sequence[str] = ('params',)
    template_ext: Sequence[str] = ('.sql',)

    def __init__(
        self,
        task_id: str,
        configuration: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        gcp_conn_id: str = 'google_cloud_default',
        **kwargs: Any,
    ) -> None:
        super().__init__(task_id=task_id, **kwargs)
        self.configuration = configuration or {}
        self.params = params or {}
        self.gcp_conn_id = gcp_conn_id

    def _get_dest_table(self) -> str:
        try:
            dt = self.configuration['query']['destinationTable']
            return f"{dt.get('projectId', '')}.{dt.get('datasetId', '')}.{dt.get('tableId', '')}"
        except (KeyError, TypeError):
            return 'unknown'

    def execute(self, context: dict[str, Any]) -> str:
        return self._get_dest_table()
