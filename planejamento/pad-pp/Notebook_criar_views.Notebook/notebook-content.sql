-- Fabric notebook source

-- METADATA ********************

-- META {
-- META   "kernel_info": {
-- META     "name": "sqldatawarehouse"
-- META   },
-- META   "dependencies": {
-- META     "lakehouse": {
-- META       "default_lakehouse_name": "",
-- META       "default_lakehouse_workspace_id": "",
-- META       "known_lakehouses": []
-- META     },
-- META     "warehouse": {
-- META       "default_warehouse": "67648cf1-d883-4425-8044-413e9dfed122",
-- META       "known_warehouses": [
-- META         {
-- META           "id": "67648cf1-d883-4425-8044-413e9dfed122",
-- META           "type": "Lakewarehouse"
-- META         },
-- META         {
-- META           "id": "0bb87127-6434-41d9-9a37-a899be63defb",
-- META           "type": "Lakewarehouse"
-- META         },
-- META         {
-- META           "id": "b0d1571f-3011-a488-43fb-8c77649b4c5a",
-- META           "type": "Datawarehouse"
-- META         }
-- META       ]
-- META     }
-- META   }
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_orgao AS
SELECT
    codigo_orgao || ' - ' || nome AS [Código e Nome Órgão]
    ,codigo_orgao AS [Código Órgão]
    ,nome AS [Nome Órgão]
    ,nome_simplificado AS [Nome Órgão Simplificado]
    ,poder AS [Poder]
FROM orgao;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_programa AS
SELECT 
  codigo_programa AS [Código Programa]
  ,p.nome AS [Nome Programa]
  ,p.codigo_programa || ' - ' || p.nome AS [Código e Nome Programa]
  ,p.objetivo AS [Objetivo Programa]
  ,CASE p.abrangencia_espacial
    WHEN 'Estadual' THEN 'Estado'
    WHEN 'Municipal' THEN 'Município'
    WHEN 'Regional' THEN 'Região'
  END AS [Abrangência Espacial]
  ,p.tipo as [Tipo]
  ,p.diagnostico as [Diagnóstico Programa]
  ,CASE p.classificacao
    WHEN 'Melhoria de Gestão de Políticas Públicas' THEN 'Melhoria de Gestão' 
    ELSE p.classificacao
  END AS [Classificação]
  ,p.codigo_orgao_responsavel as [Código Órgão Responsável Programa]
  ,o.nome AS [Órgão Responsável]
  ,o.poder AS [Poder Órgão Responsável]
FROM programa p
JOIN orgao o ON p.codigo_orgao_responsavel = o.codigo_orgao
WHERE p.tipo != 'Padrão';
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_orgao_executor_programa AS
SELECT
  vp.codigo_programa   AS [Código Programa]
  ,vp.codigo_orgao     AS [Código Órgão]
  ,o.nome_simplificado AS [Órgão Executor]
FROM vinculo_programa vp
JOIN orgao o ON o.codigo_orgao = vp.codigo_orgao

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_indicador AS
SELECT 
  i.codigo_indicador            AS [Código Indicador]
  ,i.nome                       AS [Nome Indicador]
  ,i.unidade_de_medida          AS [Unidade de Medida]
  ,i.tipo                       AS [Tipo de Indicador]
  ,CASE i.polaridade
    WHEN 'Positiva' THEN 'Quanto maior, melhor'
    WHEN 'Negativa' THEN 'Quanto menor, melhor'
  END AS [Polaridade]
  ,CASE i.base_geografica
    WHEN 'Estadual' THEN 'Estado'
    WHEN 'Municipal' THEN 'Município'
    WHEN 'Regional' THEN 'Região'
  END AS [Base Geográfica]
  ,i.forma_de_totalizacao_anual AS [Forma de Totalização Anual]
  ,i.forma_de_totalizacao_ppa   AS [Forma de Totalização PPA]
  ,i.periodicidade              AS [Periodicidade]
  ,i.meta_final_ppa             AS [Meta ao Final do PPA]
  ,i.categoria                  AS [Categoria Indicador]
  ,COALESCE(i.codigo_produto, 9999*10000 + i.codigo_programa) AS [Código Produto]
  ,i.codigo_indicador || ' - ' || i.nome AS [Código e Nome Indicador]
  ,i.codigo_orgao               AS [Código Órgão Responsável Indicador]
  ,i.codigo_programa            AS [Código Programa]
  ,o.nome_simplificado          AS [Órgão Responsável]
  ,i.codigo_programa || ' - ' || pgm.nome AS [Nome Programa]
  -- ,i.meta_anual_1               AS [Meta Ano 1]
  -- ,i.meta_anual_2               AS [Meta Ano 2]
  -- ,i.meta_anual_3               AS [Meta Ano 3]
  -- ,i.meta_anual_4               AS [Meta Ano 4]
 -- ,CASE
 --   WHEN i.meta_anual_1 IS NOT NULL
 --     OR i.meta_anual_2 IS NOT NULL
 --     OR i.meta_anual_3 IS NOT NULL
 --     OR i.meta_anual_4 IS NOT NULL THEN 'Sim'
 --   ELSE 'Não'
 -- END AS [Possui Metas Anuais]
  ,i.descricao                  AS [Descrição]
  ,i.fonte                      AS [Fonte]
  ,i.valor_linha_de_base        AS [Valor Linha de Base]
  ,i.periodo_linha_de_base      AS [Período Linha de Base]
  ,i.explicacao_meta_ppa        AS [Explicação Meta ao Final do PPA]
  -- [Linha de Base Correta]
  ,i.soma_acoes                 AS [Totalização do Indicador é Somatório das Metas das Ações]
  ,i.soma_uos                   AS [Totalização da Ação é Somatório das Metas das UOs]
FROM indicador i
JOIN orgao o ON i.codigo_orgao = o.codigo_orgao
LEFT JOIN programa pgm ON i.codigo_programa = pgm.codigo_programa;
GO;

-- Linha de Base Correta = IF(AND(NOT(ISBLANK(Indicador[Valor Linha de Base])), IF(Indicador[Polaridade] == "Quanto maior, melhor", ISBLANK(COUNTROWS(FILTER(RELATEDTABLE('Indicador Apuração'), 'Indicador Apuração'[Meta do Ano] >= Indicador[Valor Linha de Base]))), ISBLANK(COUNTROWS(FILTER(RELATEDTABLE('Indicador Apuração'), 'Indicador Apuração'[Meta do Ano] <= Indicador[Valor Linha de Base]))))), "Sim", "Não")
-- Possui Metas Anuais = IF(AND(NOT(ISBLANK(Indicador[Meta ao Final do PPA])), ISBLANK(COUNTROWS(FILTER(RELATEDTABLE('Indicador Apuração'), ISBLANK('Indicador Apuração'[Meta do Ano]))))), "Sim", "Não")

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_meta_indicador AS
SELECT
  codigo_indicador          AS [Código Indicador]
  ,ano                      AS [Ano]
  ,CASE fase
   WHEN 'PPA' THEN 1
   WHEN 'LDO' THEN 2
   WHEN 'LOA' THEN 3
   WHEN 'Revisão PPA' THEN 34
  END AS [Código Fase]
  ,fase                     AS [Sigla Fase]
  ,CASE
   WHEN ano % 4 = 0 THEN meta_anual_1
   WHEN ano % 4 = 1 THEN meta_anual_2
   WHEN ano % 4 = 2 THEN meta_anual_3
   WHEN ano % 4 = 3 THEN meta_anual_4
  END                       AS [Meta]
  ,'Anual'                  AS [Tipo Meta]
FROM meta_indicador
UNION
SELECT
  codigo_indicador          AS [Código Indicador]
  ,ano                      AS [Ano]
  ,CASE fase
   WHEN 'PPA' THEN 1
   WHEN 'LDO' THEN 2
   WHEN 'LOA' THEN 3
   WHEN 'Revisão PPA' THEN 34
  END AS [Código Fase]
  ,fase                     AS [Sigla Fase]
  ,meta_final_ppa           AS [Meta]
  ,'Final do PPA'           AS [Tipo Meta]
FROM meta_indicador
UNION -- Hack temporário, apenas para carregar as metas de 2027
SELECT
  codigo_indicador           AS [Código Indicador]
  ,2027                      AS [Ano]
  ,CASE fase
   WHEN 'PPA' THEN 1
   WHEN 'LDO' THEN 2
   WHEN 'LOA' THEN 3
   WHEN 'Revisão PPA' THEN 34
  END AS [Código Fase]
  ,fase                     AS [Sigla Fase]
  ,meta_anual_4             AS [Meta]
  ,'Anual'           AS [Tipo Meta]
FROM meta_indicador
WHERE ano = 2026;
GO;

-- Não há a fase RLOP (adicionar posteriormente à DB_PAD_PP)
-- Não há informações na DB_PAD_PP das metas estabelecidas para os anos seguintes, adicionar quando possível

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_produto AS
(
SELECT
  9999*10000 + codigo_programa         AS [Código Produto]
  ,'INDICADORES DE RESULTADO'          AS [Nome Produto]
  ,'INDICADORES DE RESULTADO'          AS [Código e Nome Produto]
  ,codigo_programa                     AS [Código Programa]
  ,codigo_programa || ' - ' || nome    AS [Programa e Produto para Busca Textual]
  ,NULL                                AS [Descrição Produto]
  ,CAST(0 AS BIT)                      AS [Produto Prioritário]
  ,'Não'                               AS [Meta Prioritária]
  ,'Finalístico'                       AS [Classificação Produto]
FROM programa
)
UNION
(
SELECT
  pdt.codigo_produto                   AS [Código Produto]
  ,pdt.nome                            AS [Nome Produto]
  ,pdt.codigo_produto || ' - ' || pdt.nome AS [Código e Nome Produto]
  ,pdt.codigo_programa                 AS [Código Programa]
  ,pdt.codigo_programa || ' - ' || pgm.nome || ' ' || pdt.nome [Programa e Produto para Busca Textual]
  ,pdt.descricao                       AS [Descrição Produto]
  ,pdt.prioritario                     AS [Produto Prioritário]
  ,CASE 
   WHEN pdt.prioritario = 1 THEN 'Sim'
   WHEN pdt.prioritario = 0 THEN 'Não'
  END [Meta Prioritária]
  ,CASE pdt.classificacao
    WHEN 'Melhoria de Gestão de Políticas Públicas' THEN 'Melhoria de Gestão'
    ELSE pdt.classificacao
  END                   AS [Classificação Produto]
FROM produto pdt
JOIN programa pgm ON pdt.codigo_programa = pgm.codigo_programa
WHERE pdt.classificacao != 'Apoio Administrativo'
);
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_acao AS
SELECT
  a.codigo_acao || '.' || va.codigo_orgao || '.' || va.codigo_programa || '.' || va.codigo_produto AS [Código Ação]
  ,a.codigo_acao || ' - ' || a.nome AS [Código e Nome Ação]
  ,va.codigo_orgao                  AS [Código Órgão]
  ,va.codigo_programa               AS [Código Programa]
  ,va.codigo_produto                AS [Código Produto]
  ,a.nome                           AS [Denominação]
  ,a.nome_sucinto                   AS [Denominação Sucinta]
  ,a.descricao                      AS [Descrição]
  ,a.finalidade                     AS [Finalidade]
  ,a.forma_de_implementacao         AS [Formas de Implementação]
  ,va.codigo_programa || ' - ' || pgm.nome || ' ' || va.codigo_produto || ' - ' || pdt.nome AS [Programa e Produto para Busca Textual]
  ,a.tipo                           AS [Tipo de Ação]
FROM acao a
JOIN (SELECT distinct codigo_orgao, codigo_programa, codigo_produto, codigo_acao FROM vinculo_acao) va ON va.codigo_acao = a.codigo_acao
LEFT JOIN programa pgm ON pgm.codigo_programa = va.codigo_programa
LEFT JOIN produto pdt ON pdt.codigo_produto = va.codigo_produto;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_politica_publica AS
SELECT
  vpp.codigo_produto AS [Código Produto]
  ,pp.nome AS [Política Pública]
  ,pp.descricao AS [Política Pública Descrição]
FROM politica_publica pp
JOIN (SELECT DISTINCT codigo_produto, codigo_politica_publica FROM vinculo_politica_publica)
 vpp ON vpp.codigo_politica_publica = pp.codigo_politica_publica;
 GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_objetivo_estrategico AS
SELECT
  oe.codigo_oe            AS [Código]
  ,oe.nome             AS [Nome]
  ,oe.descricao        AS [Descrição]
  ,voe.codigo_programa AS [Código Programa]
FROM objetivo_estrategico oe
JOIN vinculo_objetivo_estrategico voe ON oe.codigo_oe = voe.codigo_oe;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_categoria_economica AS
SELECT
  codigo_categoria_economica                   AS [Código Categoria]
  ,nome                                        AS [Descrição Categoria]
  ,codigo_categoria_economica || ' - ' || nome AS [Categoria Descritivo]
FROM categoria_economica;
GO;

CREATE OR ALTER VIEW dbo.v_elemento_de_despesa AS
SELECT
  codigo_elemento_de_despesa                   AS [Código Elemento]
  ,nome                                        AS [Descrição Elemento]
  ,codigo_elemento_de_despesa || ' - ' || nome AS [Elemento Descritivo]
FROM elemento_de_despesa;
GO;

CREATE OR ALTER VIEW dbo.v_grupo_de_despesa AS
SELECT
  codigo_natureza_de_despesa AS [Código Grupo]
  ,nome                      AS [Descrição Grupo]
  ,codigo_natureza_de_despesa || ' - ' || nome AS [Grupo Descritivo]
FROM grupo_de_despesa;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_acao_uo AS
SELECT DISTINCT
  codigo_acao || '.' || codigo_orgao || '.' || codigo_programa || '.' || codigo_produto AS [Código Ação]
  ,codigo_uo  AS [Código UO]
FROM vinculo_acao;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_ods AS
SELECT DISTINCT
  codigo_ods AS [Código ODS]
  ,imagem    AS [Imagem]
  ,url       AS [URL]
FROM tabelas_externas.dbo.ods;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_beneficiario AS
SELECT DISTINCT
  vb.codigo_produto AS [Código Produto]
  ,b.nome           AS [Beneficiário]
FROM beneficiario b
JOIN vinculo_beneficiario vb ON b.codigo_beneficiario = vb.codigo_beneficiario;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_produto_ods AS
SELECT
  vo.codigo_produto 					     AS [Código Produto]
  ,o.codigo_ods       						 AS [Código ODS]
  ,o.nome                                    AS [Nome ODS]
  ,mo.codigo_meta_ods 						 AS [Código Meta]
  ,mo.nome                                   AS [Nome Meta]
  ,CAST(o.codigo_ods AS VARCHAR(2)) || '.' || CAST(mo.codigo_meta_ods AS VARCHAR(2)) AS [Código Completo Meta]
FROM ods_pad_pp o
JOIN meta_ods mo ON o.codigo_ods = mo.codigo_ods
JOIN (
   SELECT DISTINCT
     codigo_produto
     ,codigo_ods
    FROM vinculo_ods
    ) vo ON vo.codigo_ods = o.codigo_ods;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_unidade_orcamentaria AS
SELECT
  uo.codigo_orgao || ' - ' || o.nome_simplificado AS [Órgão]
  ,uo.codigo_uo 		               AS [Código UO]
  ,uo.nome                           AS [Nome UO]
  ,uo.tipo_de_administracao          AS [Tipo Administração]
  ,o.poder AS [Poder]
  ,CASE ativo
     WHEN 1 THEN 'ATIVO'
     WHEN 0 THEN 'INATIVO'
  END AS [Status]
  ,uo.codigo_uo || ' - ' || uo.nome AS [UO Descritiva]
FROM unidade_orcamentaria uo
JOIN orgao o ON o.codigo_orgao = uo.codigo_orgao 

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_regiao_administrativa AS
SELECT
  codigo                  AS [Código]
  ,municipio              AS [Município]
  ,regiao_administrativa  AS [Região Administrativa]
  ,regiao_de_governo      AS [Região de Governo]
  ,regiao_metropolitana   AS [Região Metropolitana]
  ,'São Paulo'            AS [Estado]
  ,UPPER(municipio)       AS [Nome Município Uppercase]
FROM raw_tabelas_externas.dbo.seade_regionalizacoes_sp;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_unidade_administrativa AS
SELECT
    orgao AS [Órgão],
    CASE 
        WHEN CHARINDEX('-', unidade_orcamentaria) > 0 
        THEN TRIM(LEFT(unidade_orcamentaria, CHARINDEX('-', unidade_orcamentaria) - 1))
        ELSE TRIM(unidade_orcamentaria)
    END AS [Código UO],
    CASE 
        WHEN CHARINDEX('-', unidade_orcamentaria) > 0 
        THEN TRIM(SUBSTRING(unidade_orcamentaria, CHARINDEX('-', unidade_orcamentaria) + 1, LEN(unidade_orcamentaria)))
        ELSE NULL
    END AS [Nome UO],
    unidade_gestora        AS [Unidade Gestora],
    unidade_administrativa AS [Unidade Administrativa],
    nivel                  AS [Nível],
    tipo_administracao     AS [Tipo Administração],
    poder                  AS [Poder],
    CASE 
        WHEN CHARINDEX('-', municipio) > 0 
        THEN TRIM(LEFT(municipio, CHARINDEX('-', municipio) - 1))
        ELSE TRIM(municipio)
    END AS [Código Município],
    CASE 
        WHEN CHARINDEX('-', municipio) > 0 
        THEN TRIM(SUBSTRING(municipio, CHARINDEX('-', municipio) + 1, LEN(municipio)))
        ELSE NULL
    END AS [Nome Município],
    status                 AS [Status]
FROM raw_tabelas_externas.dbo.dados_ua;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_paineis_impacto AS
SELECT
  codigo_oe        AS [Código OE]
  ,imagem          AS [Imagem]
  ,powerbi_impacto AS [PowerBI Impacto]
  ,nome            AS [Nome]
  ,anexo_metodologico AS [Anexo Metodológico]
FROM raw_tabelas_externas.dbo.paineis_impacto;
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_indicador_apuracao AS
WITH t AS
(
  SELECT
   ami.codigo_indicador
   ,ami.ano
   ,ami.mes
   ,CASE 
    WHEN aai.forma_de_totalizacao_anual != 'Somatória'
      OR aai.polaridade = 'Negativa' THEN aai.meta
    ELSE
      ROUND(NULLIF(CASE aai.periodicidade
        WHEN 'Mensal'         THEN (aai.meta / 12) * (ami.mes /  1)
        WHEN 'Bimestral'      THEN (aai.meta /  6) * (ami.mes /  2)
        WHEN 'Trimestral'     THEN (aai.meta /  4) * (ami.mes /  3)
        WHEN 'Quadrimestral'  THEN (aai.meta /  3) * (ami.mes /  4)
        WHEN 'Semestral'      THEN (aai.meta /  2) * (ami.mes /  6)
        WHEN 'Anual'          THEN (aai.meta /  1) * (ami.mes / 12)
      END, 0), 2)
   END                              AS [Meta Esperada no Ano]
  ,CASE 
    WHEN i.forma_de_totalizacao_ppa != 'Somatória'
      OR aai.polaridade = 'Negativa' THEN i.meta_final_ppa
    ELSE
      ROUND(NULLIF(CASE aai.periodicidade
        WHEN 'Mensal'         THEN ((i.meta_final_ppa / 4) * (ami.ano - 1)) + ((i.meta_final_ppa / (4 * 12)) * (ami.mes /  1))
        WHEN 'Bimestral'      THEN ((i.meta_final_ppa / 4) * (ami.ano - 1)) + ((i.meta_final_ppa / (4 *  6)) * (ami.mes /  2))
        WHEN 'Trimestral'     THEN ((i.meta_final_ppa / 4) * (ami.ano - 1)) + ((i.meta_final_ppa / (4 *  4)) * (ami.mes /  3))
        WHEN 'Quadrimestral'  THEN ((i.meta_final_ppa / 4) * (ami.ano - 1)) + ((i.meta_final_ppa / (4 *  3)) * (ami.mes /  4))
        WHEN 'Semestral'      THEN ((i.meta_final_ppa / 4) * (ami.ano - 1)) + ((i.meta_final_ppa / (4 *  2)) * (ami.mes /  6))
        WHEN 'Anual'          THEN ((i.meta_final_ppa / 4) * (ami.ano - 1)) + ((i.meta_final_ppa / (4 *  1)) * (ami.mes / 12))
      END, 0), 2)
  END                              AS [Meta Esperada no PPA]
  FROM apuracao_mensal_indicador ami
   JOIN apuracao_anual_indicador aai ON
      ami.codigo_indicador = aai.codigo_indicador
  AND ami.ano = aai.ano
  JOIN indicador i ON i.codigo_indicador = ami.codigo_indicador
)

SELECT
  ami.codigo_indicador             AS [Código Indicador]
  ,aai.meta                        AS [Meta do Ano]
  ,ami.valor_apurado               AS [Valor Apurado no Mês]
  ,ami.comentario_de_execucao      AS [Comentário da Execução]
  ,ami.analise_de_monitoramento    AS [Análise de Monitoramento]
  ,ami.data_de_referencia          AS [Mês Apuração]
  ,ami.valor_apurado_acumulado     AS [Valor Apurado Acumulado no Ano]
  ,ami.valor_apurado_acumulado_ppa AS [Valor Apurado Acumulado no PPA]
  ,ami.codigo_produto              AS [Código Produto]
  ,t.[Meta Esperada no Ano]
  ,t.[Meta Esperada no PPA]
  
  
  ,ami.taxa_de_atingimento         AS [Percentual de Cumprimento da Meta do Ano]
  ,ami.taxa_de_atingimento_ppa     AS [Percentual de Cumprimento da Meta do PPA]
  
  ,CAST(CASE ami.status
    WHEN 'Descontinuado' THEN 1
    ELSE 0
  END AS BIT)                        AS [Indicador Descontinuado?]
  ,ami.taxa_orcamento                AS [Liquidado no Ano / Dotação Atualizada (em %)]
  ,CAST(CASE ami.status 
    WHEN 'Apurado' THEN 1
    ELSE 0
  END AS BIT) AS [Houve Apuração no Mês?]

  ,COALESCE(t.[Meta Esperada no Ano], 0) / NULLIF(aai.meta, 0)     AS [Percentual de Cumprimento Esperado da Meta do Ano]
  ,COALESCE(t.[Meta Esperada no PPA], 0) / NULLIF(i.meta_final_ppa, 0) AS [Percentual de Cumprimento Esperado da Meta do PPA]

 -- [Última Apuração Esperada]
 -- [É Último Mês de Apuração?]
 -- [É Última Apuração do Ano?]
 -- [Ano Apuração]
 -- [% Ajustado Cumprimento da Meta do Ano]
 -- [Apuração Não Realizada Indevidamente]
 -- [Apuração Física / Execução Orçamentária]
 -- [ID Apuração]
 -- [Índice de Defasagem de Apuração Física]
 -- [Resultado do Ano Satisfatório?]
FROM apuracao_mensal_indicador ami
JOIN apuracao_anual_indicador aai ON
      ami.codigo_indicador = aai.codigo_indicador
  AND ami.ano = aai.ano
JOIN indicador i ON i.codigo_indicador = ami.codigo_indicador
JOIN t ON t.codigo_indicador = ami.codigo_indicador AND t.ano = ami.ano AND t.mes = ami.mes
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_apuracao_acao AS
WITH 
orc_acum_ppa AS
(
SELECT
  ano + 1 ano
  ,codigo_acao
  ,codigo_orgao
  ,codigo_programa
  ,codigo_produto

  ,SUM(dotacao_inicial) OVER (
  	PARTITION BY codigo_acao, codigo_orgao, codigo_programa, codigo_produto
    ORDER BY ano ASC
  	ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS dotacao_inicial_ppa
  
  ,SUM(dotacao_atual) OVER (
  	PARTITION BY codigo_acao, codigo_orgao, codigo_programa, codigo_produto
    ORDER BY ano ASC
  	ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS dotacao_atual_ppa
  
   ,SUM(disponivel) OVER (
  	PARTITION BY codigo_acao, codigo_orgao, codigo_programa, codigo_produto
    ORDER BY ano ASC
  	ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS disponivel_acum_ppa
  
  ,SUM(liquidado) OVER (
  	PARTITION BY codigo_acao, codigo_orgao, codigo_programa, codigo_produto
    ORDER BY ano ASC
  	ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS liquidado_acum_ppa
  
FROM apuracao_anual_acao
)

SELECT
  ama.data_de_referencia                         AS [Mês Apuração]
  ,ama.codigo_acao || '.' || ama.codigo_orgao || '.' || ama.codigo_programa || '.' || ama.codigo_produto AS [Código Ação]
  ,ama.dotacao_inicial_sigeo                     AS [Dotação Inicial do Ano]
  ,ama.dotacao_atual_sigeo					     AS [Dotação no Mês]
  ,ama.liquidado_sigeo							 AS [Liquidação no Mês]
  ,ama.liquidado_acumulado_sigeo                 AS [Liquidação Acumulada no Ano]
  ,ama.taxa_orcamento                            AS [Liquidado no Ano / Dotação Atualizada (em %)]
  ,ama.disponivel 								 AS [Dotação Disponível no Mês]
  ,ama.liquidado_acumulado_sigeo - ama.disponivel    AS [Contingenciado no Mês]
  ,ama.liquidacao_esperada_mes 					 AS [Liquidação Esperada no Mês]
  ,ama.liquidacao_esperada_ano                   AS [Liquidação Esperada no Ano]
  ,ama.liquidacao_esperada_ppa                   AS [Liquidação Esperada no PPA]

  ,ama.custo_anual_unitario_inicial_esperado_no_ano AS [Custo Anual Unitário Inicial Esperado no Ano]
  ,ama.custo_anual_unitario_esperado_no_ano         AS [Custo Anual Unitário Esperado no Ano]
  ,ama.custo_anual_unitario_apurado_no_ano          AS [Custo Anual Unitário Apurado no Ano]

  ,COALESCE(ama.liquidado_acumulado_sigeo, 0) + COALESCE(oap.liquidado_acum_ppa, 0)  AS [Liquidação Acumulada no PPA]
  ,COALESCE(ama.dotacao_inicial_sigeo, 0)     + COALESCE(oap.dotacao_inicial_ppa, 0) AS [Dotação Inicial Acumulada no PPA]
  ,COALESCE(ama.dotacao_atual_sigeo, 0)       + COALESCE(oap.dotacao_atual_ppa, 0)   AS [Dotação Acumulada no PPA]
  ,COALESCE(ama.disponivel_acumulado, 0)      + COALESCE(oap.disponivel_acum_ppa, 0) AS [Dotação Disponível Acumulada no PPA]

  -- [É Última Apuração do Ano?]
  -- [ID Apuração]

FROM apuracao_mensal_acao ama
LEFT JOIN orc_acum_ppa oap ON 
	 oap.ano = ama.ano
 AND oap.codigo_acao = ama.codigo_acao
 AND oap.codigo_orgao = ama.codigo_orgao
 AND oap.codigo_programa = ama.codigo_programa
 AND oap.codigo_produto = ama.codigo_produto;
 GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

CREATE OR ALTER VIEW dbo.v_apuracao_acao_detalhada AS
SELECT
  DATEFROMPARTS(s.ano, s.mes, 1)        AS [Mês Apuração]
  ,s.codigo_acao || '.' || s.codigo_orgao || '.' || s.codigo_programa || '.' || vaa.codigo_produto AS [Código Ação]
  ,s.codigo_orgao 					    AS [Código Órgão]
  ,s.codigo_programa				    AS [Código Programa]
  ,vaa.codigo_produto                   AS [Código Produto]
  ,s.codigo_uo 						    AS [Código UO]
  ,s.codigo_categoria_economica 	    AS [Código Categoria]
  ,s.codigo_natureza_de_despesa 	    AS [Código Grupo]
  ,s.codigo_elemento_de_despesa   	    AS [Código Elemento]
  ,COALESCE(s.dotacao_inicial, 0) 			 	    AS [Dotação Inicial do Ano]
  ,s.dotacao_atual					    AS [Dotação no Mês]
  ,s.liquidado                    	    AS [Liquidação no Mês]
  ,s.liquidado_acumulado			    AS [Liquidação Acumulada no Ano]
  ,s.disponivel					        AS [Dotação Disponível no Mês]
  ,'SIGEO'							    AS [Fonte]
  ,s.liquidado_acumulado / NULLIF(s.dotacao_atual, 0)   AS [Liquidado no Ano / Dotação Atualizada (em %)]
  ,s.liquidado_acumulado - s.disponivel   AS [Contingenciado no Mês]
  ,s.liquidacao_esperada_mes            AS [Liquidação Esperada no Mês]
  ,s.liquidacao_esperada_ano            AS [Liquidação Esperada no Ano]
  -- [É Última Apuração do Ano?]
FROM sigeo s
JOIN vinculo_acao_ano vaa ON
  	  s.ano = vaa.ano 
  AND s.codigo_orgao = vaa.codigo_orgao
  AND s.codigo_programa = vaa.codigo_programa
  AND s.codigo_acao = vaa.codigo_acao
  AND s.codigo_uo = vaa.codigo_uo
GO;

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************


-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }
