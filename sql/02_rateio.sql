-- PI 6 — Rateio por distrito. Peso: consumidores BT do alimentador (ponte 3b) ou área do conjunto (ponte 3).
-- Executado em ordem por pi6.database.montar_banco. Resultados são associações, não causa.

-- Interrupções por distrito. A parte do alimentador/conjunto fora da capital fica de fora (peso soma menos de 1), como no ETL 02.
CREATE OR REPLACE VIEW v_interrupcoes_distrito AS
SELECT i.ano, i.data, i.num_ordem, i.cod_alimentador, i.cod_conjunto, i.metodo_local,
       a.cd_distrito, a.nm_distrito, a.frac_do_alimentador AS peso,
       i.chi * a.frac_do_alimentador AS chi, i.n_uc_afetadas * a.frac_do_alimentador AS n_uc_afetadas,
       i.duracao_min, i.ide_motivo, i.conta_no_dec, i.expurgada_do_dec, i.programada, i.duracao_suspeita,
       i.causa_grupo, i.causa_detalhe, i.causa_arvore, i.causa_vento, i.causa_descarga,
       i.causa_animais, i.causa_meio_ambiente
FROM v_interrupcoes i
JOIN alimentador_distrito a ON a.versao_bdgd = i.versao_ponte AND a.cod_alimentador = i.cod_alimentador
WHERE i.metodo_local LIKE 'alimentador%'
UNION ALL
SELECT i.ano, i.data, i.num_ordem, i.cod_alimentador, i.cod_conjunto, i.metodo_local,
       c.cd_distrito, c.nm_distrito, c.frac_do_conjunto AS peso,
       i.chi * c.frac_do_conjunto, i.n_uc_afetadas * c.frac_do_conjunto,
       i.duracao_min, i.ide_motivo, i.conta_no_dec, i.expurgada_do_dec, i.programada, i.duracao_suspeita,
       i.causa_grupo, i.causa_detalhe, i.causa_arvore, i.causa_vento, i.causa_descarga,
       i.causa_animais, i.causa_meio_ambiente
FROM v_interrupcoes i
JOIN conjunto_distrito c ON c.versao_bdgd = i.versao_ponte AND c.cod_conjunto = i.cod_conjunto
WHERE i.metodo_local = 'conjunto';

-- Ocorrências por distrito (área do conjunto, renormalizada na capital). Conjunto ausente da ponte do ano usa a ponte da outra versão (decisão 17).
CREATE OR REPLACE VIEW v_ocorrencias_distrito AS
WITH ponte AS (
    SELECT versao_bdgd, cod_conjunto, cd_distrito, nm_distrito,
           frac_do_conjunto / sum(frac_do_conjunto) OVER (PARTITION BY versao_bdgd, cod_conjunto) AS peso
    FROM conjunto_distrito),
     existe AS (SELECT DISTINCT versao_bdgd, cod_conjunto FROM conjunto_distrito),
     outra AS (SELECT cod_conjunto, max(versao_bdgd) AS versao FROM existe GROUP BY 1),
     o AS (SELECT o.*, coalesce(e.versao_bdgd, x.versao) AS versao_ponte
           FROM v_ocorrencias o
           LEFT JOIN existe e ON e.versao_bdgd = o.versao_bdgd AND e.cod_conjunto = o.cod_conjunto
           LEFT JOIN outra x ON x.cod_conjunto = o.cod_conjunto)
SELECT o.ano, o.data, o.num_ocorrencia, o.cod_conjunto, o.versao_ponte, p.cd_distrito, p.nm_distrito, p.peso,
       o.canal, o.causa_grupo, o.causa_meio_ambiente, o.causa_arvore, o.tempo_suspeito,
       o.tempo_preparo_min, o.tempo_deslocamento_min, o.tempo_execucao_min, o.tempo_total_min
FROM o JOIN ponte p ON p.versao_bdgd = o.versao_ponte AND p.cod_conjunto = o.cod_conjunto;
