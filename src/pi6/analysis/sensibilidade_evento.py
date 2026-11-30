"""Teste de sensibilidade do dia de evento (critérios A–F) e de quedas de árvore × rede aérea.

Base da decisão 18 (critério D). Só consultas; usa tabelas temporárias, o banco não é alterado.
Grava PI6_processado/_controle/sensibilidade_relatorio.txt
Executar:  python -m pi6.analysis.sensibilidade_evento
"""
import polars as pl

from pi6.config import CONTROLE
from pi6.database.conexao import abrir_banco, mostrar, tabela
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(16)
pl.Config.set_tbl_width_chars(220)
pl.Config.set_fmt_str_lengths(40)

# critério -> condição do dia (r = rajada, c = chuva, q = quedas de árvore; número = percentil)
CRITERIOS = {
    "A_clima_p99":        "r >= r99 OR c >= c99",
    "B_clima_p98":        "r >= r98 OR c >= c98",
    "C_clima_p97":        "r >= r97 OR c >= c97",
    "D_clima_p99_quedas": "r >= r99 OR c >= c99 OR q >= q99",
    "E_clima_p98_quedas": "r >= r98 OR c >= c98 OR q >= q98",
    "F_so_quedas_p99":    "q >= q99",
}
DIAS_CONHECIDOS = ["2023-11-03", "2023-11-04", "2024-10-11", "2025-12-10", "2018-11-24", "2024-01-08", "2025-01-07"]


def montar_criterios(con):
    con.execute("""CREATE TEMP TABLE lim AS SELECT
        quantile_cont(rajada_max_ms, 0.97) AS r97, quantile_cont(rajada_max_ms, 0.98) AS r98,
        quantile_cont(rajada_max_ms, 0.99) AS r99, quantile_cont(chuva_total_mm, 0.97) AS c97,
        quantile_cont(chuva_total_mm, 0.98) AS c98, quantile_cont(chuva_total_mm, 0.99) AS c99,
        quantile_cont(quedas_arvore, 0.98) AS q98, quantile_cont(quedas_arvore, 0.99) AS q99
        FROM v_dia""")
    ev = ",\n".join(f"coalesce({cond}, false) AS ev_{k}" for k, cond in CRITERIOS.items())
    jan = ",\n".join(f"(ev_{k} OR coalesce(lag(ev_{k}) OVER (ORDER BY data), false)) AS jan_{k}" for k in CRITERIOS)
    con.execute(f"""CREATE TEMP TABLE dia_crit AS
        WITH b AS (SELECT d.data, d.ano, d.chi, d.rajada_max_ms AS r, d.chuva_total_mm AS c, d.quedas_arvore AS q, l.*
                   FROM v_dia d CROSS JOIN lim l)
        SELECT data, ano, chi, r, c, q, {ev} FROM b""")
    con.execute(f"CREATE TEMP TABLE crit AS SELECT *, {jan}, rank() OVER (ORDER BY chi DESC) AS posicao_chi FROM dia_crit")
    mostrar(con, "Limites (cidade, por dia)", """
        SELECT round(r97, 1) AS rajada_p97, round(r98, 1) AS rajada_p98, round(r99, 1) AS rajada_p99,
               round(c97, 1) AS chuva_p97, round(c98, 1) AS chuva_p98, round(c99, 1) AS chuva_p99,
               round(q98, 0) AS quedas_p98, round(q99, 0) AS quedas_p99 FROM lim""")
    print(f"  Dias sem rajada medida na cidade: {con.execute('SELECT count(*) FROM v_dia WHERE rajada_max_ms IS NULL').fetchall()[0][0]}")


def resumo_criterios(con):
    linhas = []
    total = con.execute("SELECT sum(chi) FROM crit").fetchall()[0][0]
    for k in CRITERIOS:
        r = con.execute(f"""SELECT count(*) FILTER (WHERE ev_{k}), count(*) FILTER (WHERE jan_{k}),
                                   sum(chi) FILTER (WHERE jan_{k}),
                                   count(*) FILTER (WHERE jan_{k} AND posicao_chi <= 15),
                                   count(*) FILTER (WHERE jan_{k} AND posicao_chi <= 50),
                                   median(chi) FILTER (WHERE ev_{k}), median(chi) FILTER (WHERE NOT jan_{k})
                            FROM crit""").fetchall()[0]
        linhas.append({"criterio": k, "dias_evento": r[0], "dias_janela": r[1],
                       "pct_dias": round(r[1] / 2922, 3), "parte_chi": round((r[2] or 0) / total, 3),
                       "top15_pegos": r[3], "top50_pegos": r[4],
                       "chi_mediano_evento_mi": round((r[5] or 0) / 1e6, 3), "chi_mediano_fora_mi": round((r[6] or 0) / 1e6, 3)})
    print("\nResumo por critério (janela = dia de evento + dia seguinte)")
    print(pl.DataFrame(linhas))
    print("  Bom critério: poucos dias, boa parte do CHI e a maior parte dos piores dias, com base física.")

    cols = ", ".join(f"jan_{k} AS {k[:1]}" for k in CRITERIOS)
    mostrar(con, "20 dias de maior CHI: quais critérios pegam (letra = critério)", f"""
        SELECT posicao_chi AS pos, data, round(chi / 1e6, 2) AS chi_mi, r AS rajada, c AS chuva, q AS quedas, {cols}
        FROM crit WHERE posicao_chi <= 20 ORDER BY posicao_chi""")
    datas = ", ".join(f"DATE '{d}'" for d in DIAS_CONHECIDOS)
    mostrar(con, "Dias conhecidos", f"""
        SELECT posicao_chi AS pos, data, round(chi / 1e6, 2) AS chi_mi, r AS rajada, c AS chuva, q AS quedas, {cols}
        FROM crit WHERE data IN ({datas}) ORDER BY data""")
    mostrar(con, "Parte do CHI na janela, por ano", "SELECT ano, " + ", ".join(
        f"round(sum(chi) FILTER (WHERE jan_{k}) / sum(chi), 2) AS {k[:1]}" for k in CRITERIOS) + " FROM crit GROUP BY ano ORDER BY ano")


def ranking_distritos(con):
    somas = ", ".join(f"sum(d.chi) FILTER (WHERE c.jan_{k}) AS {k}" for k in CRITERIOS)
    medias = ", ".join(f"avg(coalesce(x.{k}, 0) / a.n_consumidores) AS {k}" for k in CRITERIOS)
    df = tabela(con, f"""
        WITH x AS (SELECT d.cd_distrito, d.ano, {somas}
                   FROM v_interrupcoes_distrito d JOIN crit c USING (data) GROUP BY ALL)
        SELECT a.cd_distrito, a.nm_distrito, {medias}
        FROM v_distrito_ano a LEFT JOIN x ON x.cd_distrito = a.cd_distrito AND x.ano = a.ano
        GROUP BY ALL""")
    top_a = set(df.sort("A_clima_p99", descending=True, nulls_last=True).head(15)["nm_distrito"])
    linhas = []
    for k in CRITERIOS:
        top = set(df.sort(k, descending=True, nulls_last=True).head(15)["nm_distrito"])
        linhas.append({"criterio": k, "spearman_com_A": round(df.select(pl.corr("A_clima_p99", k, method="spearman")).item(), 3),
                       "top15_em_comum_com_A": len(top & top_a)})
    print("\nO ranking dos distritos (horas em evento por consumidor/ano) muda com o critério?")
    print(pl.DataFrame(linhas))
    print("Top 15 por critério:")
    print(pl.DataFrame({k[:1]: df.sort(k, descending=True, nulls_last=True).head(15)["nm_distrito"] for k in CRITERIOS}))


def quedas_rede(con):
    print(f"\n{'=' * 90}\nQUEDAS DE ÁRVORE × REDE AÉREA (entre distritos; associação, não causa)")
    df = tabela(con, """
        SELECT s.nm_distrito, s.nm_regiao_05, s.horas_evento_ano, s.horas_ano, s.quedas_arvore_km2_ano, s.pct_rede_aerea,
               s.quedas_arvore_km2_ano * s.area_km2 / nullif(r.km_mt_aerea, 0) * 100 AS quedas_100km_aereo_ano,
               s.quedas_arvore_km2_ano * s.pct_rede_aerea AS quedas_km2_x_aerea
        FROM v_distrito_resumo s LEFT JOIN rede_distrito r ON r.cd_distrito = s.cd_distrito AND r.versao_bdgd = 2021""")
    grupos = {"todos (96)": df, "sem o Centro": df.filter(pl.col("nm_regiao_05") != "Centro"),
              "rede aérea >= 80%": df.filter(pl.col("pct_rede_aerea") >= 0.8)}
    linhas = []
    for nome, g in grupos.items():
        for alvo in ("horas_evento_ano", "horas_ano"):
            linhas.append({"grupo": nome, "n": g.height, "alvo": alvo, **{
                f: round(g.select(pl.corr(alvo, f, method="spearman")).item(), 2)
                for f in ("quedas_arvore_km2_ano", "quedas_100km_aereo_ano", "quedas_km2_x_aerea", "pct_rede_aerea")}})
    print(pl.DataFrame(linhas))
    print("\n10 distritos com mais quedas por 100 km de rede aérea:")
    print(df.sort("quedas_100km_aereo_ano", descending=True, nulls_last=True).head(10).select(
        "nm_distrito", pl.col("quedas_100km_aereo_ano").round(1), pl.col("horas_evento_ano").round(1),
        pl.col("horas_ano").round(1), pl.col("pct_rede_aerea").round(2)))


def main():
    con = abrir_banco()
    print(f"{'=' * 90}\nSENSIBILIDADE DO DIA DE EVENTO")
    montar_criterios(con)
    resumo_criterios(con)
    ranking_distritos(con)
    quedas_rede(con)
    con.close()


if __name__ == "__main__":
    with relatorio(CONTROLE / "sensibilidade_relatorio.txt", exigir_raiz=False):
        main()
