"""
Testes unitários de arquitetura, Operators, regras SQL Medalhão e estrutura Terraform.
"""
from __future__ import annotations

import re
from pathlib import Path

from dags.operators.custom_extractors import RestApiToGCSOperator, SQLServerToGCSOperator
from dags.pipelines.medallion_pedidos_dag import TENANTS, load_sql

ROOT = Path(__file__).resolve().parent.parent


class TestCustomOperators:
    def test_sql_server_operator_gera_uri_particionada(self):
        op = SQLServerToGCSOperator(
            task_id="extrair_pedidos",
            mssql_conn_id="mssql_filial_sul",
            sql_query="SELECT id_pedido FROM dbo.pedidos",
            bucket_name="novadist-lakehouse-landing-dev",
            gcs_object_path="erp/pedidos/filial_sul",
            partition_date="2026-11-27",
        )
        uri = op.build_gcs_uri()
        assert uri == "gs://novadist-lakehouse-landing-dev/erp/pedidos/filial_sul/dt_extracao=2026-11-27/data.parquet"

    def test_sql_server_operator_execute_retorna_metadados(self):
        op = SQLServerToGCSOperator(
            task_id="extrair_pedidos",
            mssql_conn_id="mssql_filial_sul",
            sql_query="SELECT id_pedido FROM dbo.pedidos",
            bucket_name="novadist-lakehouse-landing-dev",
            gcs_object_path="/erp/pedidos/filial_sul/",
            partition_date="2026-11-27",
        )
        res = op.execute({})
        assert res["status"] == "extracted"
        assert res["source_system"] == "mssql_filial_sul"

    def test_rest_api_operator_gera_uri_json(self):
        op = RestApiToGCSOperator(
            task_id="extrair_crm",
            http_conn_id="crm_rest_api",
            endpoint="/v1/oportunidades",
            bucket_name="novadist-lakehouse-landing-dev",
            gcs_object_path="crm/oportunidades",
            partition_date="2026-11-27",
        )
        res = op.execute({})
        assert res["gcs_uri"].endswith("dt_extracao=2026-11-27/payload.json")
        assert res["status"] == "extracted"


class TestMedallionSQLRules:
    def test_silver_merge_pedidos_idempotente_e_deduplicado(self):
        sql = load_sql("silver/merge_pedidos.sql")
        assert "MERGE" in sql.upper()
        assert "ROW_NUMBER()" in sql.upper()
        assert "dt_pedido" in sql
        assert "ROUND(" in sql.upper()

    def test_gold_merge_fato_pedido_sem_select_star_e_com_round(self):
        sql = load_sql("gold/merge_fato_pedido.sql")
        assert "MERGE" in sql.upper()
        assert not re.search(r"SELECT\s+\*", sql, re.IGNORECASE)
        assert "ROUND(" in sql.upper()
        assert "dt_pedido" in sql

    def test_tenants_configurados_sem_duplicidade(self):
        ids = [t["id"] for t in TENANTS]
        assert len(ids) == len(set(ids))
        assert len(TENANTS) >= 3


class TestTerraformStructure:
    def test_modulos_obrigatorios_existem(self):
        for modulo in ["iam", "storage", "bigquery", "composer"]:
            tf_file = ROOT / "infra" / "modules" / modulo / "main.tf"
            assert tf_file.exists(), f"Módulo Terraform ausente: {modulo}"

    def test_ambientes_dev_e_prod_configurados(self):
        assert (ROOT / "infra" / "environments" / "dev.tfvars").exists()
        assert (ROOT / "infra" / "environments" / "prod.tfvars").exists()

    def test_nenhuma_credencial_hardcoded_nos_arquivos_tf(self):
        for tf_file in (ROOT / "infra").rglob("*.tf"):
            conteudo = tf_file.read_text(encoding="utf-8")
            assert "ghp_" not in conteudo
            assert "BEGIN PRIVATE KEY" not in conteudo
