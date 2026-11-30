"""Análises por distrito e por dia: correções, dias de evento, ranking de horas sem energia, regiões, fatores.

Só consultas; o banco não é alterado. Grava PI6_processado/_controle/analises_distrito_relatorio.txt
Resultados são associações entre distritos, não causa.
Executar:  python -m pi6.analysis.analises_distrito
"""
import polars as pl

from pi6.config import CONTROLE
from pi6.database.conexao import abrir_banco, mostrar, tabela
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(16)
pl.Config.set_tbl_width_chars(220)
pl.Config.set_fmt_str_lengths(40)


def main():
    con = abrir_banco()
    print(f"\n{'=' * 90}\nCORREÇÕES")
    mostrar(con, "Ocorrências com distrito (peso somado ÷ ocorrências), por versão da ponte usada", """
        SELECT ano <= 2019 AS ate_2019, versao_ponte, round(sum(peso), 0) AS peso
        FROM v_ocorrencias_distrito GROUP BY ALL ORDER BY 1 DESC, 2""")
    print(f"  Total: {con.execute('SELECT sum(peso) / (SELECT count(*) FROM v_ocorrencias) FROM v_ocorrencias_distrito').fetchall()[0][0]:.4f}"
          " das ocorrências com distrito")
    print(f"  Defesa Civil sem cópias idênticas: {con.execute('SELECT count(*) FROM v_defesa_civil').fetchall()[0][0]:,} "
          f"(de {con.execute('SELECT count(*) FROM defesa_civil').fetchall()[0][0]:,})")

    print(f"\n{'=' * 90}\nDIAS DE EVENTO (critério D: rajada ou chuva >= p99, ou quedas de árvore >= p99; janela = dia + dia seguinte)")
    mostrar(con, "Limites e contagem", """
        SELECT round(max(p99_rajada), 1) AS p99_rajada_ms, round(max(p99_chuva), 1) AS p99_chuva_mm, max(p99_quedas) AS p99_quedas,
               count(*) FILTER (WHERE evento) AS dias_evento, count(*) FILTER (WHERE evento_janela) AS dias_na_janela,
               round(sum(chi) FILTER (WHERE evento_janela) / sum(chi), 3) AS parte_do_chi_na_janela
        FROM v_dia""")
    mostrar(con, "Por ano: dias de evento e parte do CHI na janela", """
        SELECT ano, count(*) FILTER (WHERE evento) AS dias_evento, round(sum(chi) / 1e6, 1) AS chi_mi,
               round(sum(chi) FILTER (WHERE evento_janela) / sum(chi), 3) AS parte_janela,
               round(sum(chi_expurgado) FILTER (WHERE evento_janela) / nullif(sum(chi_expurgado), 0), 3) AS parte_expurgado_na_janela
        FROM v_dia GROUP BY ano ORDER BY ano""")
    mostrar(con, "15 dias de maior CHI: caíram na janela de evento?", """
        SELECT data, round(chi / 1e6, 2) AS chi_mi, rajada_max_ms, chuva_total_mm, evento, evento_janela, quedas_arvore
        FROM v_dia ORDER BY chi DESC LIMIT 15""")

    print(f"\n{'=' * 90}\nDISTRITOS (2018–2025; horas sem energia por consumidor por ano)")
    cols = """nm_distrito, round(horas_ano, 1) AS horas_ano, round(horas_evento_ano, 1) AS horas_evento,
              round(parte_evento, 2) AS parte_evento, round(preparo_medio_evento_min, 0) AS preparo_evento,
              round(preparo_medio_normal_min, 0) AS preparo_normal, round(pct_rede_aerea, 2) AS rede_aerea,
              round(pct_pop_ipvs_alta, 2) AS ipvs_alta, round(pct_domicilios_favela, 2) AS favela,
              round(quedas_arvore_km2_ano, 1) AS quedas_km2"""
    mostrar(con, "15 distritos com MAIS horas sem energia em dias de evento", f"SELECT {cols} FROM v_distrito_resumo ORDER BY horas_evento_ano DESC LIMIT 15")
    mostrar(con, "10 distritos com MENOS", f"SELECT {cols} FROM v_distrito_resumo ORDER BY horas_evento_ano LIMIT 10")
    mostrar(con, "Por região", """
        SELECT nm_regiao_05, count(*) AS distritos, round(sum(horas_ano * n_consumidores) / sum(n_consumidores), 1) AS horas_ano,
               round(sum(horas_evento_ano * n_consumidores) / sum(n_consumidores), 1) AS horas_evento,
               round(avg(preparo_medio_evento_min), 0) AS preparo_evento, round(avg(pct_rede_aerea), 2) AS rede_aerea,
               round(avg(pct_pop_ipvs_alta), 2) AS ipvs_alta
        FROM v_distrito_resumo GROUP BY 1 ORDER BY horas_evento DESC""")

    r = tabela(con, "SELECT * EXCLUDE (geojson) FROM v_distrito_resumo")
    fatores = ["horas_normal_ano", "preparo_medio_evento_min", "preparo_medio_normal_min", "pct_rede_aerea",
               "km_mt_por_km2", "quedas_arvore_km2_ano", "pct_pop_ipvs_alta", "pct_domicilios_favela", "densidade_hab_km2"]
    print("\nSpearman entre os 96 distritos: horas em dias de evento × cada fator (associação, não causa)")
    for f in fatores:
        v = r.select(pl.corr("horas_evento_ano", f, method="spearman")).item()
        print(f"  {f:<28} {v:+.2f}")

    soma = con.execute("SELECT sum(chi) FROM v_distrito_ano").fetchall()[0][0]
    total = con.execute("SELECT sum(chi) FROM v_interrupcoes_distrito").fetchall()[0][0]
    sem = con.execute("SELECT count(*) FROM v_distrito_resumo WHERE n_consumidores IS NULL OR horas_ano IS NULL").fetchall()[0][0]
    print(f"\nConferência: CHI por distrito-ano ÷ CHI rateado = {soma / total:.4f} | distritos sem consumidores ou horas: {sem}")
    con.close()


if __name__ == "__main__":
    with relatorio(CONTROLE / "analises_distrito_relatorio.txt", exigir_raiz=False):
        main()
