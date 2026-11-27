-- Silver: deduplica e enriquece catálogo de produtos do ERP NovaDist
-- Padrão: MERGE idempotente + ROUND para campos financeiros
-- Template: {{ params.project }}.{{ params.silver }} resolvido pelo Airflow

MERGE `{{ params.project }}.{{ params.silver }}.novadist_erp_produtos` AS target
USING (
    SELECT
        id_produto,
        codigo_produto,
        descricao,
        unidade_medida,
        ROUND(preco_custo, 2)         AS preco_custo,
        ROUND(preco_venda, 2)         AS preco_venda,
        id_categoria,
        id_fornecedor,
        ativo,
        dt_atualizacao,
        extraction_timestamp,
        ROW_NUMBER() OVER (
            PARTITION BY id_produto
            ORDER BY extraction_timestamp DESC, dt_atualizacao DESC
        ) AS rn
    FROM `{{ params.project }}.{{ params.bronze }}.novadist_erp_produtos`
    WHERE DATE(dt_atualizacao) >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)
) AS source
ON target.id_produto = source.id_produto
   AND source.rn = 1
WHEN MATCHED THEN
    UPDATE SET
        target.codigo_produto    = source.codigo_produto,
        target.descricao         = source.descricao,
        target.unidade_medida    = source.unidade_medida,
        target.preco_custo       = source.preco_custo,
        target.preco_venda       = source.preco_venda,
        target.id_categoria      = source.id_categoria,
        target.id_fornecedor     = source.id_fornecedor,
        target.ativo             = source.ativo,
        target.dt_atualizacao    = source.dt_atualizacao,
        target.extraction_timestamp = source.extraction_timestamp
WHEN NOT MATCHED BY TARGET AND source.rn = 1 THEN
    INSERT (
        id_produto, codigo_produto, descricao, unidade_medida,
        preco_custo, preco_venda, id_categoria, id_fornecedor,
        ativo, dt_atualizacao, extraction_timestamp
    )
    VALUES (
        source.id_produto, source.codigo_produto, source.descricao, source.unidade_medida,
        source.preco_custo, source.preco_venda, source.id_categoria, source.id_fornecedor,
        source.ativo, source.dt_atualizacao, source.extraction_timestamp
    )
