-- PI 6 — Views de limpeza sobre as tabelas base (uma view por parquet, criadas por montar_banco.py).
-- Executado em ordem por pi6.database.montar_banco. Resultados são associações, não causa.

-- Interrupções: data do início, correção de grafia e a regra que reproduz o DEC oficial (ETL 08): motivo 0 e >= 3 min.
CREATE OR REPLACE VIEW v_interrupcoes AS
SELECT * REPLACE (replace(causa_tipo, 'PROGAMADA', 'PROGRAMADA') AS causa_tipo),
       CAST(dt_inicio AS DATE) AS data,
       (ide_motivo = 0 AND duracao_min >= 3) AS conta_no_dec,
       (ide_motivo <> 0) AS expurgada_do_dec
FROM interrupcoes;

-- Ocorrências: grafias unificadas, números repetidos marcados, campo veículo válido só de 2019 em diante.
CREATE OR REPLACE VIEW v_ocorrencias AS
SELECT * REPLACE (
         CASE WHEN upper(strip_accents(canal)) LIKE 'RECLAMA%' THEN 'Reclamação'
              WHEN upper(strip_accents(canal)) LIKE 'SISTEMA DE SUPERVIS%' THEN 'Sistema de Supervisão'
              ELSE canal END AS canal,
         replace(causa_grupo, 'NAOCLASSIFICADA', 'NAO CLASSIFICADA') AS causa_grupo),
       CAST(dt_inicio AS DATE) AS data,
       count(*) OVER (PARTITION BY ano, num_ocorrencia) AS n_mesmo_numero,
       (ano >= 2019) AS veiculo_valido
FROM ocorrencias;

-- Defesa Civil sem as cópias idênticas (mesmo id, data, tipo e ponto); demais repetições são eventos diferentes (decisão 17).
CREATE OR REPLACE VIEW v_defesa_civil AS
SELECT * EXCLUDE (_n) FROM (
    SELECT *, count(*) OVER (PARTITION BY id_ocorrencia, data) AS n_mesmo_id_data,
           row_number() OVER (PARTITION BY id_ocorrencia, data, tipo, x, y ORDER BY id_ocorrencia) AS _n
    FROM defesa_civil) WHERE _n = 1;

-- INMET: linha CIDADE (maior valor do dia entre A701 e A771).
CREATE OR REPLACE VIEW v_inmet_cidade AS
SELECT * FROM inmet_diario WHERE estacao = 'CIDADE';
