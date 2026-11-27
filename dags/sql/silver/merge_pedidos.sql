-- Camada Silver: Pedidos padronizados, deduplicados e particionados por dt_pedido
-- Estratégia: MERGE idempotente garantindo reprocessamento seguro sem duplicidade.

MERGE `{{ params.project_id }}.silver_core.pedidos` AS target
USING (
  WITH deduplicado AS (
    SELECT
      CAST(id_pedido AS STRING) AS id_pedido,
      CAST(id_filial AS INT64) AS id_filial,
      CAST(id_cliente AS INT64) AS id_cliente,
      DATE(dt_emissao) AS dt_pedido,
      ROUND(CAST(vl_total AS NUMERIC), 2) AS vl_pedido,
      CAST(qt_itens AS INT64) AS qt_itens,
      UPPER(TRIM(COALESCE(ds_status, 'DESCONHECIDO'))) AS ds_status,
      CURRENT_TIMESTAMP() AS dt_atualizacao,
      ROW_NUMBER() OVER (
        PARTITION BY CAST(id_pedido AS STRING), CAST(id_filial AS INT64)
        ORDER BY dt_atualizacao_origem DESC
      ) AS rn
    FROM `{{ params.project_id }}.bronze_core.raw_pedidos`
    WHERE DATE(dt_emissao) BETWEEN DATE_SUB(DATE('{{ ds }}'), INTERVAL 7 DAY) AND DATE('{{ ds }}')
      AND id_pedido IS NOT NULL
  )
  SELECT * EXCEPT(rn)
  FROM deduplicado
  WHERE rn = 1
) AS source
ON target.id_pedido = source.id_pedido
 AND target.id_filial = source.id_filial
 AND target.dt_pedido BETWEEN DATE_SUB(DATE('{{ ds }}'), INTERVAL 7 DAY) AND DATE('{{ ds }}')
WHEN MATCHED THEN
  UPDATE SET
    target.id_cliente = source.id_cliente,
    target.dt_pedido = source.dt_pedido,
    target.vl_pedido = source.vl_pedido,
    target.qt_itens = source.qt_itens,
    target.ds_status = source.ds_status,
    target.dt_atualizacao = source.dt_atualizacao
WHEN NOT MATCHED THEN
  INSERT (id_pedido, id_filial, id_cliente, dt_pedido, vl_pedido, qt_itens, ds_status, dt_atualizacao)
  VALUES (source.id_pedido, source.id_filial, source.id_cliente, source.dt_pedido, source.vl_pedido, source.qt_itens, source.ds_status, source.dt_atualizacao);
