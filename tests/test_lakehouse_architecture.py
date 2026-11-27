"""
Testes unitários de arquitetura, Operators, TaskGroups e estrutura Terraform.
Espelha o padrão real de produção:
  - Operators separados por arquivo (sql_server_to_gcs, gcs_to_bq, bq_insert_job)
  - BQInsertJobOperator com configuration dict (sem BQDryRunOperator)
  - task_group: decorator customizado com TaskGroup do Airflow
"""
from __future__ import annotations

import re
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'dags'))

import config.project_params as pp
from operators.sql_server_to_gcs import SQLServerToGCSOperator
from operators.gcs_to_bq import GCSToBQOperator
from operators.bq_insert_job import BQInsertJobOperator
from utils.dag import default_dag_id, default_task_group_id, get_lake_object_path, schedule_interval

ROOT = Path(__file__).resolve().parent.parent
SQL_SILVER = ROOT / "dags" / "task_groups" / "silver" / "sql"
SQL_GOLD = ROOT / "dags" / "task_groups" / "gold" / "sql"


class TestProjectParams:
    def test_bq_datasets_definidos(self):
        for attr in ("BQ_BRONZE", "BQ_SILVER", "BQ_GOLD", "BQ_DATASMART"):
            assert hasattr(pp, attr), f"pp.{attr} não encontrado"

    def test_gcs_bucket_definido(self):
        assert pp.GCS_BUCKET.startswith("novadist-lakehouse")

    def test_retry_maior_que_zero(self):
        assert pp.RETRY >= 1

    def test_ambientes_definidos_corretamente(self):
        assert pp.AIRFLOW_ENV in ("production", "development", "qa")

    def test_is_live_production_falso_em_dev(self):
        if pp.AIRFLOW_ENV != "production":
            assert pp.IS_LIVE_PRODUCTION is False


class TestDagUtils:
    def test_default_dag_id_retorna_nome_arquivo(self):
        assert default_dag_id("/dags/novadist_erp_vendas.py") == "novadist_erp_vendas"

    def test_default_dag_id_windows_path(self):
        assert default_dag_id("C:\\dags\\novadist_erp_vendas.py") == "novadist_erp_vendas"

    def test_default_task_group_id_bronze(self):
        result = default_task_group_id("/task_groups/bronze/novadist_erp_bronze.py")
        assert result == "bronze"

    def test_default_task_group_id_silver(self):
        result = default_task_group_id("/task_groups/silver/novadist_erp_silver.py")
        assert result == "silver"

    def test_default_task_group_id_gold(self):
        result = default_task_group_id("/task_groups/gold/novadist_erp_gold.py")
        assert result == "gold"

    def test_schedule_interval_em_dev_retorna_none(self):
        """Em ambiente dev/test, schedule_interval deve retornar None."""
        result = schedule_interval("5 0 * * *")
        if not pp.IS_LIVE_PRODUCTION:
            assert result is None

    def test_get_lake_object_path_formato_correto(self):
        path = get_lake_object_path(
            empresa="novadist",
            origem_dados="erp_vendas",
            nome_objeto="pedidos",
            tipo_extracao="incremental",
            tipo_arquivo="parquet",
        )
        # Padrão real: novadist/erp_vendas/pedidos/{{ data_interval_end... }}/incremental.parquet
        assert path.startswith("novadist/erp_vendas/pedidos/")
        assert "incremental.parquet" in path

    def test_get_lake_object_path_sem_tipo(self):
        path = get_lake_object_path(
            empresa="novadist",
            origem_dados="erp_vendas",
            nome_objeto="pedidos",
        )
        assert "novadist/erp_vendas/pedidos/" in path


class TestOperators:
    def test_sqlserver_operator_build_gcs_uri(self):
        op = SQLServerToGCSOperator(
            task_id="test_ext",
            mssql_conn_id="mssql_novadist_erp",
            dest_gcs_bucket="novadist-lakehouse-landing-dev",
            dest_gcs_object="novadist/erp_vendas/pedidos/2026/11/27/incremental.parquet",
            sql="SELECT * FROM dbo.pedidos",
        )
        uri = op.build_gcs_uri()
        assert uri.startswith("gs://novadist-lakehouse-landing-dev/")
        assert "novadist/erp_vendas/pedidos" in uri

    def test_sqlserver_operator_execute_retorna_metadados(self):
        op = SQLServerToGCSOperator(
            task_id="test_ext",
            mssql_conn_id="mssql_novadist_erp",
            dest_gcs_bucket="novadist-lakehouse-landing-dev",
            dest_gcs_object="/novadist/erp_vendas/pedidos/2026/11/27/incremental.parquet",
            sql="SELECT * FROM dbo.pedidos",
        )
        res = op.execute({})
        assert res["status"] == "extracted"
        assert res["conn_id"] == "mssql_novadist_erp"

    def test_sqlserver_operator_leading_slash_removido(self):
        op = SQLServerToGCSOperator(
            task_id="test_slash",
            dest_gcs_bucket="bucket",
            dest_gcs_object="/path/to/file.parquet",
            sql="SELECT 1",
        )
        uri = op.build_gcs_uri()
        assert not uri.startswith("gs:///"), f"URI com barra dupla: {uri}"

    def test_gcs_to_bq_operator_retorna_tabela_destino(self):
        op = GCSToBQOperator(
            task_id="test_bq",
            bucket="novadist-lakehouse-landing-dev",
            source_objects="novadist/erp_vendas/pedidos/*",
            dest_project="novadist-lakehouse-dev",
            dest_dataset="bronze_novadist",
            dest_table="novadist_erp_pedidos",
        )
        result = op.execute({})
        assert result == "novadist-lakehouse-dev.bronze_novadist.novadist_erp_pedidos"

    def test_gcs_to_bq_key_fields(self):
        op = GCSToBQOperator(
            task_id="test_bq_key",
            source_objects="gs://bucket/path/*",
            dest_table="novadist_erp_pedidos",
            key_fields=["id_pedido"],
        )
        assert op.key_fields == ["id_pedido"]

    def test_bq_insert_job_operator_com_configuration(self):
        """BQInsertJobOperator aceita configuration dict completo (padrão real)."""
        op = BQInsertJobOperator(
            task_id="silver_job",
            params={"project": "novadist-lakehouse-dev", "silver": "silver_novadist"},
            configuration={
                "query": {
                    "query": "novadist_erp_pedidos.sql",
                    "useLegacySql": False,
                    "destinationTable": {
                        "projectId": "novadist-lakehouse-dev",
                        "datasetId": "silver_novadist",
                        "tableId": "novadist_erp_pedidos",
                    },
                    "writeDisposition": "WRITE_APPEND",
                }
            },
        )
        result = op.execute({})
        assert "silver_novadist" in result
        assert "novadist_erp_pedidos" in result

    def test_bq_insert_job_operator_gold_write_truncate(self):
        op = BQInsertJobOperator(
            task_id="gold_fato",
            configuration={
                "query": {
                    "query": "fato_pedido.sql",
                    "useLegacySql": False,
                    "destinationTable": {
                        "projectId": "novadist-lakehouse-dev",
                        "datasetId": "gold_novadist",
                        "tableId": "fato_pedido",
                    },
                    "writeDisposition": "WRITE_TRUNCATE",
                }
            },
        )
        assert op.configuration["query"]["writeDisposition"] == "WRITE_TRUNCATE"
        result = op.execute({})
        assert "gold_novadist" in result
        assert "fato_pedido" in result


class TestSQLMedallionRules:
    def test_silver_pedidos_tem_merge_e_deduplicacao(self):
        sql = (SQL_SILVER / "novadist_erp_pedidos.sql").read_text(encoding="utf-8")
        assert "MERGE" in sql.upper()
        assert "ROW_NUMBER()" in sql.upper()
        assert "dt_pedido" in sql
        assert "ROUND(" in sql.upper()

    def test_silver_clientes_sem_select_star(self):
        sql = (SQL_SILVER / "novadist_erp_clientes.sql").read_text(encoding="utf-8")
        assert not re.search(r"SELECT\s+\*\s+FROM", sql, re.IGNORECASE)
        assert "ROW_NUMBER()" in sql.upper()

    def test_gold_fato_pedido_tem_merge_e_round(self):
        sql = (SQL_GOLD / "fato_pedido.sql").read_text(encoding="utf-8")
        assert "MERGE" in sql.upper()
        assert "ROUND(" in sql.upper()
        assert "dt_pedido" in sql
        # Regra: Gold não usa SELECT * em tabela fato
        assert not re.search(r"SELECT\s+\*", sql, re.IGNORECASE)

    def test_gold_sem_join_gold_gold(self):
        """Gold não deve fazer JOIN entre tabelas gold (anti-padrão de fan-out)."""
        sql = (SQL_GOLD / "fato_pedido.sql").read_text(encoding="utf-8")
        refs_gold = re.findall(r"gold_novadist\.\w+", sql)
        assert len(refs_gold) <= 1, f"Possível Gold JOIN Gold detectado: {refs_gold}"

    def test_silver_produtos_existe(self):
        assert (SQL_SILVER / "novadist_erp_produtos.sql").exists()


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
            assert "password" not in conteudo.lower() or "var." in conteudo.lower()

    def test_main_tf_referencia_modulos(self):
        main_tf = (ROOT / "infra" / "main.tf").read_text(encoding="utf-8")
        assert "module" in main_tf.lower()

    def test_variables_tf_existe(self):
        assert (ROOT / "infra" / "variables.tf").exists()
