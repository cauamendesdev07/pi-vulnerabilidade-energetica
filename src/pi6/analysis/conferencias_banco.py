"""Conferências do banco (feitas na montagem de 29/11): rateio, regra do DEC, Defesa Civil, RTA0102, ocorrências.

Só consultas; o banco não é alterado. Grava PI6_processado/_controle/conferencias_banco_relatorio.txt
Executar:  python -m pi6.analysis.conferencias_banco
"""
import polars as pl

from pi6.config import CONTROLE, RAIZ
from pi6.database.conexao import abrir_banco, mostrar, valor
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(16)
pl.Config.set_tbl_width_chars(220)
pl.Config.set_fmt_str_lengths(40)

INTERRUPCOES_RAW = RAIZ / "Energia" / "Aneel" / "Interrupções"
DIAS_NOV_2018 = ["2018-11-03", "2018-11-04", "2018-11-05", "2018-11-19", "2018-11-24", "2018-11-26"]


def conferir_rateio(con):
    print(f"\n{'=' * 90}\nRATEIO POR DISTRITO (soma das partes × total)")
    mostrar(con, "Interrupções: CHI rateado ÷ CHI total, por método de localização", """
        WITH t AS (SELECT metodo_local, sum(chi) AS chi_total, count(*) AS registros FROM v_interrupcoes GROUP BY 1),
             r AS (SELECT metodo_local, sum(chi) AS chi_rateado, count(DISTINCT ano || '|' || num_ordem || '|' ||
                          coalesce(cod_alimentador, '') || '|' || coalesce(cod_conjunto, '')) AS combinacoes
                   FROM v_interrupcoes_distrito GROUP BY 1)
        SELECT t.metodo_local, t.registros, round(t.chi_total / 1e6, 2) AS chi_total_mi,
               round(r.chi_rateado / 1e6, 2) AS chi_rateado_mi, round(r.chi_rateado / t.chi_total, 4) AS parte
        FROM t LEFT JOIN r USING (metodo_local) ORDER BY t.registros DESC""")
    print("  parte < 1 = trecho do alimentador/conjunto fora da capital (esperado, pequeno).")
    mostrar(con, "Ocorrências: peso somado ÷ ocorrências", """
        SELECT round(sum(peso), 0) AS peso_total, (SELECT count(*) FROM v_ocorrencias) AS ocorrencias,
               round(sum(peso) / (SELECT count(*) FROM v_ocorrencias), 4) AS parte FROM v_ocorrencias_distrito""")


def conferir_defesa_civil(con):
    print(f"\n{'=' * 90}\nDEFESA CIVIL — registros com o mesmo identificador e data")
    con.execute("""CREATE TEMP VIEW dc_marcada AS SELECT *,
                       count(*) OVER (PARTITION BY id_ocorrencia, data) AS n_mesmo_id_data,
                       row_number() OVER (PARTITION BY id_ocorrencia, data, tipo, x, y ORDER BY id_ocorrencia) > 1
                           AS copia_identica
                   FROM defesa_civil""")
    mostrar(con, "Resumo (a view v_defesa_civil já tira as cópias idênticas)", """
        SELECT count(*) FILTER (WHERE n_mesmo_id_data > 1) AS linhas_em_grupos_repetidos,
               count(DISTINCT id_ocorrencia || '|' || data) FILTER (WHERE n_mesmo_id_data > 1) AS grupos,
               count(*) FILTER (WHERE copia_identica) AS copias_identicas_retiradas
        FROM dc_marcada""")
    mostrar(con, "Os grupos repetidos diferem em quê? (por grupo)", """
        WITH g AS (
            SELECT id_ocorrencia, data, count(DISTINCT tipo) AS tipos, count(DISTINCT x || ',' || y) AS pontos,
                   count(DISTINCT cd_distrito) AS distritos
            FROM dc_marcada WHERE n_mesmo_id_data > 1 GROUP BY ALL)
        SELECT (tipos > 1) AS tipo_diferente, (pontos > 1) AS ponto_diferente,
               (distritos > 1) AS distrito_diferente, count(*) AS grupos
        FROM g GROUP BY ALL ORDER BY grupos DESC""")


def conferir_rta0102(con):
    print(f"\n{'=' * 90}\nALIMENTADOR RTA0102 (sem local no ETL 02)")
    arqs = sorted(INTERRUPCOES_RAW.glob("interrupcoes-energia-eletrica-20*.parquet"))
    arqs = [a for a in arqs if 2018 <= int(a.stem[-4:]) <= 2025]
    if not arqs:
        print("  arquivos originais de interrupções não encontrados")
        return
    lista = ", ".join(f"'{a}'" for a in arqs)
    con.execute(f"""
        CREATE TEMP TABLE rta AS
        SELECT CAST(regexp_extract(filename, '(\\d{{4}})\\.parquet$', 1) AS INT) AS ano,
               upper(regexp_replace(CAST(DscAlimentadorSubestacao AS VARCHAR), '\\s+', '', 'g')) AS cod_alimentador,
               ltrim(CAST(IdeConjuntoUnidadeConsumidora AS VARCHAR), '0') AS cod_conjunto,
               trim(CAST(DscConjuntoUnidadeConsumidora AS VARCHAR)) AS nm_conjunto,
               NumUnidadeConsumidora AS n_uc,
               date_diff('minute', DatInicioInterrupcao, DatFimInterrupcao) * NumUnidadeConsumidora / 60.0 AS chi
        FROM read_parquet([{lista}], union_by_name = true, filename = true)
        WHERE trim(SigAgente) = 'ELETROPAULO'
          AND upper(regexp_replace(CAST(DscAlimentadorSubestacao AS VARCHAR), '\\s+', '', 'g')) LIKE 'RTA%'""")
    if valor(con, "SELECT count(*) FROM rta WHERE cod_alimentador = 'RTA0102'") == 0:
        print("  nenhum registro do RTA0102 nos arquivos originais")
        return
    mostrar(con, "RTA0102 por ano e conjunto (e se o conjunto toca a capital)", """
        SELECT r.ano, r.cod_conjunto, r.nm_conjunto, count(*) AS registros, round(sum(r.chi) / 1e6, 3) AS chi_mi,
               round(max(c.frac_na_capital), 3) AS frac_conjunto_na_capital
        FROM rta r LEFT JOIN conjuntos_enelsp c
          ON c.cod_conjunto = r.cod_conjunto AND c.versao_bdgd = CASE WHEN r.ano <= 2019 THEN 2019 ELSE 2021 END
        WHERE r.cod_alimentador = 'RTA0102' GROUP BY ALL ORDER BY r.ano, registros DESC""")
    mostrar(con, "Outros alimentadores RTA: em que distritos ficam (ponte 3b)", """
        SELECT a.versao_bdgd, a.cod_alimentador, a.cod_subestacao, string_agg(DISTINCT a.nm_distrito, ', ') AS distritos,
               round(max(a.frac_alimentador_na_capital), 3) AS frac_na_capital
        FROM alimentador_distrito a WHERE a.cod_alimentador LIKE 'RTA%' GROUP BY ALL ORDER BY 1, 2""")
    mostrar(con, "Interrupções com alimentador RTA nos originais (2018–2025)", """
        SELECT cod_alimentador, count(*) AS registros, min(ano) AS de, max(ano) AS ate
        FROM rta GROUP BY ALL ORDER BY registros DESC""")
    print("  Leitura: se os conjuntos do RTA0102 estão na capital e os outros RTA também,")
    print("  é um alimentador da capital ausente das BDGD; o CHI dele (acima) entra como perda conhecida.")


def conferir_ocorrencias(con):
    print(f"\n{'=' * 90}\nOCORRÊNCIAS — conferências do ETL 07")
    mostrar(con, "1. num_ocorrencia repetido no mesmo ano: as linhas do grupo diferem em quê?", """
        WITH g AS (
            SELECT ano, num_ocorrencia, count(*) AS n,
                   count(DISTINCT dt_inicio) AS inicios, count(DISTINCT cod_conjunto) AS conjuntos,
                   count(DISTINCT num_veiculo) AS veiculos, count(DISTINCT descricao) AS causas
            FROM v_ocorrencias WHERE n_mesmo_numero > 1 GROUP BY ALL)
        SELECT (inicios > 1) AS inicio_diferente, (conjuntos > 1) AS conjunto_diferente,
               (veiculos > 1) AS veiculo_diferente, (causas > 1) AS causa_diferente,
               count(*) AS grupos, sum(n) AS linhas
        FROM g GROUP BY ALL ORDER BY linhas DESC""")
    mostrar(con, "   por ano", """
        SELECT ano, count(*) FILTER (WHERE n_mesmo_numero > 1) AS linhas_repetidas, count(*) AS linhas,
               round(count(*) FILTER (WHERE n_mesmo_numero > 1) / count(*), 4) AS parte
        FROM v_ocorrencias GROUP BY ano ORDER BY ano""")

    mostrar(con, "2. Ocorrências da capital com conjunto fora da ponte 3, por ano e versão", """
        SELECT o.ano, o.versao_bdgd, count(*) AS ocorrencias, count(DISTINCT o.cod_conjunto) AS conjuntos,
               count(*) FILTER (WHERE o.frac_na_capital IS NULL) AS conjunto_ausente_da_versao
        FROM v_ocorrencias o ANTI JOIN conjunto_distrito c
          ON c.versao_bdgd = o.versao_bdgd AND c.cod_conjunto = o.cod_conjunto
        GROUP BY ALL ORDER BY 1""")
    mostrar(con, "   conjuntos mais frequentes (e se existem na OUTRA versão da ponte)", """
        SELECT o.cod_conjunto, o.versao_bdgd, count(*) AS ocorrencias, min(o.ano) AS de, max(o.ano) AS ate,
               max(c2.nm_conjunto) AS nome_na_outra_versao
        FROM v_ocorrencias o
        ANTI JOIN conjunto_distrito c ON c.versao_bdgd = o.versao_bdgd AND c.cod_conjunto = o.cod_conjunto
        LEFT JOIN conjunto_distrito c2 ON c2.versao_bdgd <> o.versao_bdgd AND c2.cod_conjunto = o.cod_conjunto
        GROUP BY ALL ORDER BY ocorrencias DESC LIMIT 15""")

    mostrar(con, "3. Campo veículo: valores distintos por ano", """
        SELECT ano, count(DISTINCT num_veiculo) AS veiculos_distintos_no_ano,
               round(median(v), 0) AS mediana_por_dia
        FROM (SELECT ano, data, num_veiculo, count(DISTINCT num_veiculo) OVER (PARTITION BY data) AS v FROM v_ocorrencias)
        GROUP BY ano ORDER BY ano""")
    mostrar(con, "   valores mais comuns em 2018", """
        SELECT num_veiculo, count(*) AS ocorrencias FROM v_ocorrencias WHERE ano = 2018
        GROUP BY ALL ORDER BY ocorrencias DESC LIMIT 10""")

    dias = ", ".join(f"DATE '{d}'" for d in DIAS_NOV_2018)
    mostrar(con, "4. Dias de nov/2018 com mais de 2.000 ocorrências: o que aconteceu?", f"""
        WITH chi AS (SELECT data, round(sum(chi) / 1e6, 2) AS chi_mi FROM v_interrupcoes GROUP BY data),
             dc AS (SELECT data, count(*) FILTER (WHERE tipo = 'QUEDA DE ARVORE') AS quedas_arvore FROM v_defesa_civil
                    GROUP BY data),
             oc AS (SELECT data, count(*) AS ocorrencias,
                           round(avg(CASE WHEN canal = 'Sistema de Supervisão' THEN 1 ELSE 0 END), 3) AS parte_supervisao,
                           mode(causa_grupo) AS causa_mais_comum,
                           round(median(tempo_preparo_min), 0) AS preparo_mediano_min
                    FROM v_ocorrencias GROUP BY data)
        SELECT oc.data, oc.ocorrencias, oc.parte_supervisao, oc.causa_mais_comum, oc.preparo_mediano_min,
               chi.chi_mi, i.rajada_max_ms, i.chuva_total_mm, dc.quedas_arvore
        FROM oc LEFT JOIN chi USING (data) LEFT JOIN v_inmet_cidade i USING (data) LEFT JOIN dc USING (data)
        WHERE oc.data IN ({dias}) OR oc.data BETWEEN DATE '2018-11-01' AND DATE '2018-11-30'
        ORDER BY oc.data""")
    mostrar(con, "   referência: mediana diária de 2018", """
        SELECT median(n) AS ocorrencias_por_dia FROM (SELECT data, count(*) AS n FROM v_ocorrencias
        WHERE ano = 2018 GROUP BY data)""")

    mostrar(con, "5. Grafias depois da limpeza: canal", "SELECT canal, count(*) AS n FROM v_ocorrencias GROUP BY ALL ORDER BY n DESC")
    mostrar(con, "   grupo de causa", "SELECT causa_grupo, count(*) AS n FROM v_ocorrencias GROUP BY ALL ORDER BY n DESC")


def conferir_dec(con):
    print(f"\n{'=' * 90}\nREGRA DO DEC NO BANCO (conferência rápida, igual à variante d do ETL 08)")
    mostrar(con, "CHI que conta no DEC × expurgado, por ano (capital)", """
        SELECT ano, round(sum(chi) / 1e6, 1) AS chi_total_mi,
               round(sum(chi) FILTER (WHERE conta_no_dec AND NOT duracao_suspeita) / 1e6, 1) AS chi_conta_dec_mi,
               round(sum(chi) FILTER (WHERE expurgada_do_dec) / sum(chi), 3) AS parte_expurgada
        FROM v_interrupcoes GROUP BY ano ORDER BY ano""")


def main():
    con = abrir_banco()
    conferir_rateio(con)
    conferir_dec(con)
    conferir_defesa_civil(con)
    conferir_rta0102(con)
    conferir_ocorrencias(con)
    con.close()


if __name__ == "__main__":
    with relatorio(CONTROLE / "conferencias_banco_relatorio.txt", exigir_raiz=False):
        main()
