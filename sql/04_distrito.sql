-- PI 6 — Indicadores por distrito.
-- Executado em ordem por pi6.database.montar_banco. Resultados são associações, não causa.

-- Distrito × ano: horas sem energia por consumidor (total e em dias de evento), preparo, quedas de árvore.
CREATE OR REPLACE VIEW v_distrito_ano AS
WITH dia AS (SELECT data, evento_janela FROM v_dia),
     i AS (SELECT d.cd_distrito, d.ano, sum(d.chi) AS chi,
                  sum(d.chi) FILTER (WHERE dia.evento_janela) AS chi_evento,
                  sum(d.chi) FILTER (WHERE d.expurgada_do_dec) AS chi_expurgado,
                  sum(d.peso) AS registros_rateados
           FROM v_interrupcoes_distrito d JOIN dia USING (data) GROUP BY ALL),
     o AS (SELECT d.cd_distrito, d.ano, sum(d.peso) AS ocorrencias, sum(d.peso * d.tempo_preparo_min) AS preparo_soma,
                  sum(d.peso) FILTER (WHERE dia.evento_janela) AS ocorrencias_evento,
                  sum(d.peso * d.tempo_preparo_min) FILTER (WHERE dia.evento_janela) AS preparo_soma_evento
           FROM v_ocorrencias_distrito d JOIN dia USING (data) WHERE NOT d.tempo_suspeito GROUP BY ALL),
     dc AS (SELECT cd_distrito, ano, count(*) FILTER (WHERE tipo LIKE '%ARVORE%') AS quedas_arvore,
                   count(*) FILTER (WHERE tipo LIKE '%ALAGA%' OR tipo LIKE '%INUNDA%') AS alagamentos
            FROM v_defesa_civil GROUP BY ALL),
     base AS (SELECT d.cd_distrito, d.nm_distrito, a.ano, CASE WHEN a.ano <= 2019 THEN 2019 ELSE 2021 END AS versao_bdgd
              FROM distritos d CROSS JOIN (SELECT DISTINCT ano FROM interrupcoes) a)
SELECT b.*, r.n_consumidores,
       coalesce(i.chi, 0) AS chi, coalesce(i.chi_evento, 0) AS chi_evento, coalesce(i.chi_expurgado, 0) AS chi_expurgado,
       coalesce(i.chi, 0) / r.n_consumidores AS horas_por_consumidor,
       coalesce(i.chi_evento, 0) / r.n_consumidores AS horas_evento_por_consumidor,
       o.ocorrencias, o.preparo_soma, o.ocorrencias_evento, o.preparo_soma_evento,
       coalesce(dc.quedas_arvore, 0) AS quedas_arvore, coalesce(dc.alagamentos, 0) AS alagamentos
FROM base b
LEFT JOIN rede_distrito r ON r.cd_distrito = b.cd_distrito AND r.versao_bdgd = b.versao_bdgd
LEFT JOIN i ON i.cd_distrito = b.cd_distrito AND i.ano = b.ano
LEFT JOIN o ON o.cd_distrito = b.cd_distrito AND o.ano = b.ano
LEFT JOIN dc ON dc.cd_distrito = b.cd_distrito AND dc.ano = b.ano;

-- Resumo 2018–2025 por distrito, com rede, base social e GeoJSON. Exposição = quedas por 100 km de rede aérea × parte aérea; sem rede aérea = 0.
CREATE OR REPLACE VIEW v_distrito_resumo AS
WITH a AS (
    SELECT cd_distrito, count(*) AS anos, avg(horas_por_consumidor) AS horas_ano,
           avg(horas_evento_por_consumidor) AS horas_evento_ano,
           sum(chi_evento) / nullif(sum(chi), 0) AS parte_evento,
           sum(chi_expurgado) / nullif(sum(chi), 0) AS parte_expurgada,
           sum(preparo_soma) / nullif(sum(ocorrencias), 0) AS preparo_medio_min,
           sum(preparo_soma_evento) / nullif(sum(ocorrencias_evento), 0) AS preparo_medio_evento_min,
           (sum(preparo_soma) - sum(preparo_soma_evento)) / nullif(sum(ocorrencias) - sum(ocorrencias_evento), 0)
               AS preparo_medio_normal_min,
           sum(quedas_arvore) AS quedas_arvore, sum(alagamentos) AS alagamentos
    FROM v_distrito_ano GROUP BY cd_distrito)
SELECT d.cd_distrito, d.nm_distrito, d.nm_regiao_05, s.nm_subprefeitura, d.area_km2, d.lon, d.lat,
       a.horas_ano, a.horas_evento_ano, a.horas_ano - a.horas_evento_ano AS horas_normal_ano,
       a.parte_evento, a.parte_expurgada,
       a.preparo_medio_min, a.preparo_medio_evento_min, a.preparo_medio_normal_min,
       a.quedas_arvore / a.anos / d.area_km2 AS quedas_arvore_km2_ano, a.alagamentos / a.anos AS alagamentos_ano,
       a.quedas_arvore / a.anos / nullif(r.km_mt_aerea, 0) * 100 AS quedas_100km_aereo_ano,
       CASE WHEN coalesce(r.pct_rede_aerea, 0) = 0 THEN 0      -- sem rede aérea: sem exposição
            ELSE a.quedas_arvore / a.anos / nullif(r.km_mt_aerea, 0) * 100 * r.pct_rede_aerea END AS exposicao_quedas,
       r.n_consumidores, r.pct_rede_aerea, r.km_mt_aerea, r.km_mt_por_km2,
       s.populacao, s.densidade_hab_km2, s.pct_pop_ipvs_alta, s.pct_domicilios_favela, d.geojson
FROM distritos d JOIN a USING (cd_distrito)
LEFT JOIN rede_distrito r ON r.cd_distrito = d.cd_distrito AND r.versao_bdgd = 2021
LEFT JOIN distrito_social s ON s.cd_distrito = d.cd_distrito;
