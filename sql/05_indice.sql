-- PI 6 — Índice de vulnerabilidade por distrito (decisões 19 e 20).
-- Executado em ordem por pi6.database.montar_banco. Resultados são associações, não causa.

-- Valores arredondados a 6 casas antes da posição, para o ranking não depender da ordem das somas.
-- 4 componentes em posição percentil (0 = melhor, 1 = pior): impacto, resposta, exposição, social. Principal = pesos iguais (indice, posicao, classe); opção 40/20/20/20 como teste de robustez.
CREATE OR REPLACE VIEW v_indice AS
WITH p AS (
    SELECT cd_distrito, nm_distrito, nm_regiao_05, nm_subprefeitura, lon, lat, n_consumidores,
           horas_evento_ano, horas_ano, preparo_medio_evento_min, exposicao_quedas, quedas_100km_aereo_ano,
           pct_rede_aerea, pct_pop_ipvs_alta, pct_domicilios_favela,
           CASE WHEN horas_evento_ano IS NULL THEN 0.5 ELSE percent_rank() OVER (PARTITION BY horas_evento_ano IS NULL ORDER BY round(horas_evento_ano, 6)) END AS p_impacto,
           CASE WHEN preparo_medio_evento_min IS NULL THEN 0.5 ELSE percent_rank() OVER (PARTITION BY preparo_medio_evento_min IS NULL ORDER BY round(preparo_medio_evento_min, 6)) END AS p_resposta,
           CASE WHEN exposicao_quedas IS NULL THEN 0.5 ELSE percent_rank() OVER (PARTITION BY exposicao_quedas IS NULL ORDER BY round(exposicao_quedas, 6)) END AS p_exposicao,
           CASE WHEN pct_pop_ipvs_alta IS NULL THEN 0.5 ELSE percent_rank() OVER (PARTITION BY pct_pop_ipvs_alta IS NULL ORDER BY round(pct_pop_ipvs_alta, 6)) END AS p_ipvs,
           CASE WHEN pct_domicilios_favela IS NULL THEN 0.5 ELSE percent_rank() OVER (PARTITION BY pct_domicilios_favela IS NULL ORDER BY round(pct_domicilios_favela, 6)) END AS p_favela,
           geojson
    FROM v_distrito_resumo),
     i AS (
    SELECT * EXCLUDE (p_ipvs, p_favela), (p_ipvs + p_favela) / 2 AS p_social,
           0.25 * (p_impacto + p_resposta + p_exposicao + (p_ipvs + p_favela) / 2) AS indice_25,
           0.40 * p_impacto + 0.20 * (p_resposta + p_exposicao + (p_ipvs + p_favela) / 2) AS indice_40
    FROM p),
     f AS (
    SELECT *, rank() OVER (ORDER BY indice_25 DESC) AS posicao_25, rank() OVER (ORDER BY indice_40 DESC) AS posicao_40,
           ntile(5) OVER (ORDER BY indice_25) AS classe_25, ntile(5) OVER (ORDER BY indice_40) AS classe_40
    FROM i)
SELECT *, indice_25 AS indice, posicao_25 AS posicao, classe_25 AS classe,
       '2018-2025' AS periodo, 'opcao 1: 25% cada componente' AS pesos
FROM f;
