"""Índice de vulnerabilidade por distrito: ranking, regiões, robustez dos pesos e sobreposição dos componentes.

As views ficam em sql/03_dia.sql, sql/04_distrito.sql e sql/05_indice.sql (decisões 18 a 20).
Só consultas; grava PI6_processado/_controle/indice_distritos.csv e indice_relatorio.txt
O índice ordena distritos por vulnerabilidade relativa; não mede causa.
Executar:  python -m pi6.analysis.indice_vulnerabilidade
"""
import polars as pl

from pi6.config import CONTROLE, SAIDA
from pi6.database.conexao import abrir_banco, mostrar, tabela
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(16)
pl.Config.set_tbl_width_chars(220)
pl.Config.set_fmt_str_lengths(40)


def main():
    con = abrir_banco()
    print(f"\n{'=' * 90}\nCRITÉRIO D NO BANCO")
    mostrar(con, "Limites e cobertura", """
        SELECT round(max(p99_rajada), 1) AS p99_rajada, round(max(p99_chuva), 1) AS p99_chuva, max(p99_quedas) AS p99_quedas,
               count(*) FILTER (WHERE evento) AS dias_evento, count(*) FILTER (WHERE evento_janela) AS dias_janela,
               round(sum(chi) FILTER (WHERE evento_janela) / sum(chi), 3) AS parte_chi
        FROM v_dia""")
    print("  Esperado (sensibilidade, 29/11): 143 dias na janela e 41% do CHI.")

    print(f"\n{'=' * 90}\nÍNDICE DE VULNERABILIDADE (componentes em posição percentil: 0 = melhor, 1 = pior)")
    nulos = tabela(con, """SELECT count(*) FILTER (WHERE horas_evento_ano IS NULL) AS impacto,
                                  count(*) FILTER (WHERE preparo_medio_evento_min IS NULL) AS resposta,
                                  count(*) FILTER (WHERE exposicao_quedas IS NULL) AS exposicao,
                                  count(*) FILTER (WHERE pct_pop_ipvs_alta IS NULL OR pct_domicilios_favela IS NULL) AS social
                           FROM v_indice""")
    print("Distritos sem valor (ficam em 0,5 naquele componente):", nulos.to_dicts()[0])
    cols = """posicao_25 AS pos, nm_distrito, nm_regiao_05 AS regiao, round(indice_25, 3) AS indice_25,
              posicao_40 AS pos_40, classe_25 AS classe, round(p_impacto, 2) AS impacto, round(p_resposta, 2) AS resposta,
              round(p_exposicao, 2) AS exposicao, round(p_social, 2) AS social, round(horas_evento_ano, 1) AS horas_evento,
              round(preparo_medio_evento_min, 0) AS preparo_evento"""
    mostrar(con, "20 distritos MAIS vulneráveis (opção 1, pesos iguais)", f"SELECT {cols} FROM v_indice ORDER BY posicao_25 LIMIT 20")
    mostrar(con, "10 MENOS vulneráveis", f"SELECT {cols} FROM v_indice ORDER BY posicao_25 DESC LIMIT 10")
    mostrar(con, "Por região (média do índice e distritos na classe 5)", """
        SELECT nm_regiao_05 AS regiao, count(*) AS distritos, round(avg(indice_25), 3) AS indice_25_medio,
               round(avg(indice_40), 3) AS indice_40_medio, count(*) FILTER (WHERE classe_25 = 5) AS classe5_op1,
               count(*) FILTER (WHERE classe_40 = 5) AS classe5_op2
        FROM v_indice GROUP BY 1 ORDER BY indice_25_medio DESC""")

    df = tabela(con, "SELECT * EXCLUDE (geojson) FROM v_indice")
    df = df.with_columns((pl.col("p_impacto") + pl.col("p_exposicao") + pl.col("p_social")).truediv(3).alias("indice_sem_resposta"))
    print("\nO ranking muda com os pesos? (Spearman e distritos em comum no top 15)")
    top = lambda c: set(df.sort(c, descending=True).head(15)["nm_distrito"])
    for c in ("indice_40", "indice_sem_resposta"):
        r = df.select(pl.corr("indice_25", c, method="spearman")).item()
        print(f"  indice_25 × {c:<20} Spearman {r:.3f} | top 15 em comum: {len(top('indice_25') & top(c))}")
    print("  (indice_sem_resposta = impacto, exposição e social com 1/3 cada; só para conferir a sobreposição)")
    mudam = df.filter(pl.col("classe_25") != pl.col("classe_40"))
    print(f"  Distritos que mudam de classe (quintil) entre as opções 1 e 2: {mudam.height} "
          f"(mais de 1 classe: {mudam.filter((pl.col('classe_25') - pl.col('classe_40')).abs() > 1).height})")
    print(df.group_by("classe_25", "classe_40").len().sort("classe_40")
            .pivot(on="classe_40", index="classe_25", values="len").sort("classe_25", descending=True).fill_null(0))
    print("  (linhas = classe na opção 1, colunas = classe na opção 2; 5 = mais vulnerável)")
    print("\nSpearman entre os componentes (sobreposição):")
    comp = ["p_impacto", "p_resposta", "p_exposicao", "p_social"]
    print(pl.DataFrame({"componente": comp, **{c: [round(df.select(pl.corr(a, c, method="spearman")).item(), 2) for a in comp]
                                                for c in comp}}))

    (SAIDA / "_controle").mkdir(parents=True, exist_ok=True)
    df.sort("posicao_25").write_csv(SAIDA / "_controle/indice_distritos.csv")
    print(f"\nTabela completa: {SAIDA / '_controle/indice_distritos.csv'}")
    con.close()


if __name__ == "__main__":
    with relatorio(CONTROLE / "indice_relatorio.txt", exigir_raiz=False):
        main()
