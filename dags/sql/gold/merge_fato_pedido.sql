-- Camada Gold: Fato Pedido analítica (particionada por dt_pedido e clusterizada por id_filial)
-- Regras: apenas regras de negócio já consolidadas na Silver, sem Gold JOIN Gold, valores monetários com ROUND(..., 2).

MERGE `{{ params.project_id }}.gold_core.fato_pedido` AS target
USING (
  SELECT
    p.id_pedido,
    p.id_filial,
    p.id_cliente,
    p.dt_pedido,
    ROUND(p.vl_pedido, 2) AS vl_pedido,
    p.qt_itens,
    p.ds_status,
    FORMAT_DATE('%Y%m', p.dt_pedido) AS anomes,
    CURRENT_TIMESTAMP() AS dt_carga_gold
  FROM `{{ params.project_id }}.silver_core.pedidos` AS p
  WHERE p.dt_pedido BETWEEN DATE_SUB(DATE('{{ ds }}'), INTERVAL 7 DAY) AND DATE('{{ ds }}')
    AND p.ds_status NOT IN ('CANCELADO', 'RASCUNHO')
) AS source
ON target.id_pedido = source.id_pedido
 AND target.id_filial = source.id_filial
 AND target.dt_pedido BETWEEN DATE_SUB(DATE('{{ ds }}'), INTERVAL 7 DAY) AND DATE('{{ ds }}')
WHEN MATCHED THEN
  UPDATE SET
    target.id_cliente = source.id_cliente,
    target.vl_pedido = source.vl_pedido,
    target.qt_itens = source.qt_itens,
    target.ds_status = source.ds_status,
    target.dt_carga_gold = source.dt_carga_gold
WHEN NOT MATCHED THEN
  INSERT (id_pedido, id_filial, id_cliente, dt_pedido, vl_pedido, qt_itens, ds_status, anomes, dt_carga_gold)
  VALUES (source.id_pedido, source.id_filial, source.id_cliente, source.dt_pedido, source.vl_pedido, source.qt_itens, source.ds_status, source.anomes, source.dt_carga_gold);
