-- Camada Silver: Cadastro de Clientes padronizado e deduplicado
CREATE OR REPLACE TABLE `{{ params.project }}.{{ params.silver }}.novadist_erp_clientes` AS
WITH deduplicado AS (
  SELECT
    CAST(id_cliente AS INT64) AS id_cliente,
    CAST(id_filial AS INT64) AS id_filial,
    TRIM(UPPER(nm_cliente)) AS nm_cliente,
    REGEXP_REPLACE(COALESCE(nr_documento, ''), r'[^0-9]', '') AS nr_documento,
    UPPER(TRIM(sg_estado)) AS sg_estado,
    CURRENT_TIMESTAMP() AS dt_atualizacao,
    ROW_NUMBER() OVER (
      PARTITION BY CAST(id_cliente AS INT64), CAST(id_filial AS INT64)
      ORDER BY dt_atualizacao_origem DESC
    ) AS rn
  FROM `{{ params.project }}.{{ params.bronze }}.novadist_erp_clientes`
  WHERE id_cliente IS NOT NULL
)
SELECT * EXCEPT(rn)
FROM deduplicado
WHERE rn = 1;
