-- PI 6 — Cidade por dia e marcação do dia de evento.
-- Executado em ordem por pi6.database.montar_banco. Resultados são associações, não causa.

-- Dia de evento = critério D (decisão 18): rajada ou chuva da cidade >= p99, ou quedas de árvore >= p99. Janela = dia + dia seguinte.
CREATE OR REPLACE VIEW v_dia AS
WITH chi AS (
    SELECT data, sum(chi) AS chi,
           sum(chi) FILTER (WHERE conta_no_dec AND NOT duracao_suspeita) AS chi_dec,
           sum(chi) FILTER (WHERE expurgada_do_dec) AS chi_expurgado,
           count(*) AS registros_interrupcao
    FROM v_interrupcoes GROUP BY data),
     dc AS (
    SELECT data, count(*) FILTER (WHERE tipo LIKE '%ARVORE%') AS quedas_arvore,
           count(*) FILTER (WHERE tipo LIKE '%ALAGA%' OR tipo LIKE '%INUNDA%') AS alagamentos,
           count(*) FILTER (WHERE tipo LIKE '%DESLIZ%') AS deslizamentos
    FROM v_defesa_civil GROUP BY data),
     base AS (
    SELECT o.data, year(o.data) AS ano, i.rajada_max_ms, i.chuva_total_mm,
           coalesce(c.chi, 0) AS chi, coalesce(c.chi_dec, 0) AS chi_dec,
           coalesce(c.chi_expurgado, 0) AS chi_expurgado, coalesce(c.registros_interrupcao, 0) AS registros_interrupcao,
           coalesce(d.quedas_arvore, 0) AS quedas_arvore, coalesce(d.alagamentos, 0) AS alagamentos,
           coalesce(d.deslizamentos, 0) AS deslizamentos,
           o.qtd_ocorrencias, o.veiculos_distintos, o.mediana_tempo_preparo_min, o.mediana_tempo_total_min,
           u.qtd_falta_energia AS ouvidoria_falta_energia
    FROM ocorrencias_diaria o
    LEFT JOIN v_inmet_cidade i USING (data) LEFT JOIN chi c USING (data)
    LEFT JOIN dc d USING (data) LEFT JOIN ouvidoria_diaria u USING (data)),
     lim AS (
    SELECT quantile_cont(rajada_max_ms, 0.99) AS p99_rajada, quantile_cont(chuva_total_mm, 0.99) AS p99_chuva,
           quantile_cont(quedas_arvore, 0.99) AS p99_quedas FROM base),
     ev AS (
    SELECT b.*, l.p99_rajada, l.p99_chuva, l.p99_quedas,
           (coalesce(b.rajada_max_ms >= l.p99_rajada, false) OR coalesce(b.chuva_total_mm >= l.p99_chuva, false)
            OR b.quedas_arvore >= l.p99_quedas) AS evento,
           'D: rajada ou chuva >= p99, ou quedas de arvore >= p99' AS criterio_evento
    FROM base b CROSS JOIN lim l)
SELECT *, (evento OR coalesce(lag(evento) OVER (ORDER BY data), false)) AS evento_janela FROM ev;
