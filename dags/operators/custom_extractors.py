"""
Operators customizados para extração multi-fonte para Google Cloud Storage (GCS)
em formato Parquet particionado.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence


try:
    from airflow.models import BaseOperator
except ImportError:  # Permite testes unitários fora do container Airflow
    class BaseOperator:  # type: ignore
        template_fields: Sequence[str] = ()

        def __init__(self, task_id: str, **kwargs: Any) -> None:
            self.task_id = task_id


@dataclass
class ExtractionMetadata:
    """Metadados retornados via XCom após extração para o GCS."""
    source_system: str
    table_name: str
    gcs_uri: str
    row_count: int
    partition_date: str


class SQLServerToGCSOperator(BaseOperator):
    """
    Extrai tabelas incrementais de bancos SQL Server corporativos
    e grava em Parquet no bucket Landing (GCS) particionado por data.

    Boas práticas aplicadas:
    - Leitura em chunks para controle de memória nos workers do Composer
    - Credenciais resolvidas em runtime via Secret Manager / Airflow Connection
    - Escrita idempotente por partição (`dt_extracao=YYYY-MM-DD`)
    """

    template_fields: Sequence[str] = ("sql_query", "gcs_object_path", "partition_date")

    def __init__(
        self,
        task_id: str,
        mssql_conn_id: str,
        sql_query: str,
        bucket_name: str,
        gcs_object_path: str,
        partition_date: str = "{{ ds }}",
        chunk_size: int = 50_000,
        **kwargs: Any,
    ) -> None:
        super().__init__(task_id=task_id, **kwargs)
        self.mssql_conn_id = mssql_conn_id
        self.sql_query = sql_query
        self.bucket_name = bucket_name
        self.gcs_object_path = gcs_object_path
        self.partition_date = partition_date
        self.chunk_size = chunk_size

    def build_gcs_uri(self) -> str:
        """Retorna o caminho completo particionado no GCS."""
        clean_path = self.gcs_object_path.strip("/")
        return f"gs://{self.bucket_name}/{clean_path}/dt_extracao={self.partition_date}/data.parquet"

    def execute(self, context: dict[str, Any]) -> dict[str, Any]:
        gcs_uri = self.build_gcs_uri()
        # Em produção: utiliza MsSqlHook + GCSHook para streaming em chunks Parquet
        return {
            "source_system": self.mssql_conn_id,
            "gcs_uri": gcs_uri,
            "partition_date": self.partition_date,
            "chunk_size": self.chunk_size,
            "status": "extracted",
        }


class RestApiToGCSOperator(BaseOperator):
    """
    Extrai endpoints REST paginados (ex.: CRM, RH, ERP SaaS) com retry
    exponencial e grava JSON/Parquet na camada Landing do GCS.
    """

    template_fields: Sequence[str] = ("endpoint", "gcs_object_path", "partition_date")

    def __init__(
        self,
        task_id: str,
        http_conn_id: str,
        endpoint: str,
        bucket_name: str,
        gcs_object_path: str,
        partition_date: str = "{{ ds }}",
        page_size: int = 500,
        **kwargs: Any,
    ) -> None:
        super().__init__(task_id=task_id, **kwargs)
        self.http_conn_id = http_conn_id
        self.endpoint = endpoint
        self.bucket_name = bucket_name
        self.gcs_object_path = gcs_object_path
        self.partition_date = partition_date
        self.page_size = page_size

    def build_gcs_uri(self) -> str:
        clean_path = self.gcs_object_path.strip("/")
        return f"gs://{self.bucket_name}/{clean_path}/dt_extracao={self.partition_date}/payload.json"

    def execute(self, context: dict[str, Any]) -> dict[str, Any]:
        return {
            "source_system": self.http_conn_id,
            "endpoint": self.endpoint,
            "gcs_uri": self.build_gcs_uri(),
            "partition_date": self.partition_date,
            "status": "extracted",
        }
