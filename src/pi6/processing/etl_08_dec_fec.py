# =============================================================================
# PI 6 — ETL 08: DEC/FEC oficiais da Enel SP (2018–2019) e conferência do nosso cálculo
# Onde executar: Google Colab, depois da Seção 0 e dos ETLs 01 e 02. Nova seção 3.9 do notebook.
#
# Lê (somente leitura):
#   PI6/Energia/Aneel/Indicador de Continuidade/indicadores-continuidade-coletivos-2010-2019.parquet
#   PI6_processado/Energia/ANEEL/conjuntos_enelsp.parquet        (ETL 01: % do conjunto na capital)
#   PI6_processado/Energia/ANEEL/interrupcoes_enelsp_sp.parquet  (ETL 02: para a conferência)
#
# Filtro: SigAgente = ELETROPAULO, AnoIndice 2018–2019, conjuntos que tocam a capital.
# Grava (PI6_processado/Energia/ANEEL/):
#   dec_fec_enelsp.parquet   formato longo: conjunto × ano × período × indicador (todos os indicadores)
#   PI6_processado/_controle/etl_08_relatorio.txt
#
# Conferência: DEC calculado = Σ CHI / consumidores do conjunto (horas); FEC = Σ UC afetadas / consumidores.
# Testa 4 variantes de filtro para ver qual chega mais perto do oficial — isso também testa a
# hipótese de que o IdeMotivoInterrupcao = 3 marca as interrupções em situação de emergência.
# Só conjuntos com >= 95% da área na capital entram na conferência (o ETL 02 só tem a capital).
# DEC/FEC de 2020+ ainda não está no Drive. Nada vai ao R2.
# =============================================================================

import polars as pl
import pyarrow.parquet as pq

from pi6.config import RAIZ, SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(14)
pl.Config.set_tbl_width_chars(200)
pl.Config.set_fmt_str_lengths(50)

DESTINO = SAIDA / "Energia" / "ANEEL"
ORIGEM = RAIZ / "Energia" / "Aneel" / "Indicador de Continuidade" / "indicadores-continuidade-coletivos-2010-2019.parquet"
ANOS = range(2018, 2020)
VERSAO = 2019                                              # BDGD que vale para 2018–2019
FRAC_CONFERENCIA = 0.95
VARIANTES = {
    "a_todas":             pl.lit(True),
    "b_dur>=3min":         pl.col("duracao_min") >= 3,
    "c_dur>=3min_sem_m3":  (pl.col("duracao_min") >= 3) & (pl.col("ide_motivo").fill_null(-1) != 3),
    "d_dur>=3min_motivo0": (pl.col("duracao_min") >= 3) & (pl.col("ide_motivo") == 0),
}


def ler_colunas(arq, colunas):
    """Lê só as colunas pedidas via pyarrow: o arquivo tem geometria (geoarrow.wkb), que o Polars do Colab não abre."""
    return pl.from_arrow(pq.read_table(arq, columns=colunas))


# ----------------------------------------------------------------------------- leitura
def ler_oficial():
    assert ORIGEM.exists(), f"Arquivo não encontrado: {ORIGEM}"
    df = (pl.scan_parquet(ORIGEM)
            .filter(pl.col("SigAgente").str.strip_chars() == "ELETROPAULO")
            .select(pl.col("IdeConjUndConsumidoras").cast(pl.Utf8).alias("cod_conjunto"),
                    pl.col("DscConjUndConsumidoras").str.strip_chars().alias("nm_conjunto_aneel"),
                    pl.col("SigIndicador").str.strip_chars().alias("indicador"),
                    pl.col("AnoIndice").cast(pl.Int32).alias("ano"),
                    pl.col("NumPeriodoIndice").cast(pl.Int32).alias("periodo"),
                    pl.col("VlrIndiceEnviado").alias("valor"))
            .collect())
    print(f"Enel SP no arquivo (2010–2019): {df.height:,} linhas, {df['cod_conjunto'].n_unique()} conjuntos, "
          f"anos {df['ano'].min()}–{df['ano'].max()}")
    df = df.filter(pl.col("ano").is_in(list(ANOS)))
    print(f"Em {ANOS.start}–{ANOS.stop - 1}: {df.height:,} linhas | duplicatas exatas: {df.height - df.unique().height:,}")
    return df.unique(maintain_order=True)


def na_capital(df):
    c = (ler_colunas(DESTINO / "conjuntos_enelsp.parquet", ["cod_conjunto", "nm_conjunto", "versao_bdgd",
                                                            "frac_na_capital"])
           .filter(pl.col("versao_bdgd") == VERSAO).drop("versao_bdgd")
           .with_columns(pl.col("cod_conjunto").cast(pl.Utf8)))
    fora = df.join(c, on="cod_conjunto", how="anti")["cod_conjunto"].n_unique()
    df = df.join(c, on="cod_conjunto", how="inner").with_columns(pl.lit(VERSAO, pl.Int32).alias("versao_bdgd"))
    print(f"Conjuntos que tocam a capital (BDGD {VERSAO}): {df['cod_conjunto'].n_unique()} | "
          f"conjuntos da Enel fora da capital (descartados): {fora}")
    sem = c.join(df.select("cod_conjunto").unique(), on="cod_conjunto", how="anti")
    print(f"Conjuntos da capital SEM indicador oficial: {sem.height} {sem['nm_conjunto'].head(10).to_list()}")
    return df


# ----------------------------------------------------------------------------- conferências
def perfil(df):
    print(f"\n{'=' * 90}\nINDICADORES DISPONÍVEIS (capital, {ANOS.start}–{ANOS.stop - 1})")
    print(df.group_by("indicador").agg(pl.len().alias("linhas"), pl.col("cod_conjunto").n_unique().alias("conjuntos"),
                                       pl.col("periodo").min().alias("periodo_min"),
                                       pl.col("periodo").max().alias("periodo_max"),
                                       pl.col("valor").median().round(3).alias("mediana"))
            .sort("linhas", descending=True))
    print("  Os que importam: DEC (horas) e FEC (vezes) apurados; os outros ficam gravados para consulta.")
    print("Períodos do DEC por ano (esperado: 1 a 12 = meses):")
    print(df.filter(pl.col("indicador") == "DEC").group_by("ano", "periodo").len().sort("ano", "periodo")
            .pivot(on="ano", index="periodo", values="len"))
    rep = df.height - df.unique(["cod_conjunto", "indicador", "ano", "periodo"]).height
    print(f"Repetições de conjunto+indicador+ano+período com valores diferentes: {rep:,}")


def oficial_mensal(df):
    return (df.filter(pl.col("indicador").is_in(["DEC", "FEC"]) & pl.col("periodo").is_between(1, 12))
              .group_by("cod_conjunto", "ano", "periodo", "indicador").agg(pl.col("valor").first())
              .pivot(on="indicador", index=["cod_conjunto", "ano", "periodo"], values="valor")
              .rename({"DEC": "dec_oficial", "FEC": "fec_oficial"}))


def calculado_mensal(filtro):
    i = (pl.scan_parquet(DESTINO / "interrupcoes_enelsp_sp.parquet")
           .filter(pl.col("ano").is_in(list(ANOS)) & ~pl.col("duracao_suspeita") & filtro)
           .group_by(pl.col("cod_conjunto").cast(pl.Utf8), pl.col("ano").cast(pl.Int32),
                     pl.col("dt_inicio").dt.month().cast(pl.Int32).alias("periodo"))
           .agg(pl.col("chi").sum(), pl.col("n_uc_afetadas").sum(), pl.col("n_consumidores_conjunto").max())
           .collect())
    return i.with_columns((pl.col("chi") / pl.col("n_consumidores_conjunto")).alias("dec_calc"),
                          (pl.col("n_uc_afetadas") / pl.col("n_consumidores_conjunto")).alias("fec_calc"))


def conferencia(df):
    arq = DESTINO / "interrupcoes_enelsp_sp.parquet"
    if not arq.exists():
        print("\n(interrupcoes_enelsp_sp.parquet não encontrado: conferência pulada)")
        return
    alvo = df.filter(pl.col("frac_na_capital") >= FRAC_CONFERENCIA).select("cod_conjunto").unique()
    of = oficial_mensal(df).join(alvo, on="cod_conjunto")
    print(f"\n{'=' * 90}\nCONFERÊNCIA: DEC/FEC oficial × calculado das interrupções (ETL 02)")
    print(f"Conjuntos com >= {FRAC_CONFERENCIA:.0%} na capital: {alvo.height} | meses oficiais: {of.height:,}")
    linhas, anual_melhor = [], None
    for nome, filtro in VARIANTES.items():
        c = calculado_mensal(filtro)
        j = of.join(c.select("cod_conjunto", "ano", "periodo", "dec_calc", "fec_calc"),
                    on=["cod_conjunto", "ano", "periodo"], how="left").with_columns(
            pl.col("dec_calc").fill_null(0), pl.col("fec_calc").fill_null(0))
        anual = j.group_by("cod_conjunto", "ano").agg(pl.col("^(dec|fec)_.*$").sum())
        validos = anual.filter(pl.col("dec_oficial") > 0)
        linhas.append({
            "variante": nome,
            "spearman_DEC_mes": j.select(pl.corr("dec_calc", "dec_oficial", method="spearman")).item(),
            "spearman_DEC_ano": anual.select(pl.corr("dec_calc", "dec_oficial", method="spearman")).item(),
            "spearman_FEC_ano": anual.select(pl.corr("fec_calc", "fec_oficial", method="spearman")).item(),
            "razao_DEC_ano_mediana": validos.select((pl.col("dec_calc") / pl.col("dec_oficial")).median()).item(),
            "razao_FEC_ano_mediana": validos.filter(pl.col("fec_oficial") > 0)
                                            .select((pl.col("fec_calc") / pl.col("fec_oficial")).median()).item(),
            "conj_ano_calc_zero": validos.filter(pl.col("dec_calc") == 0).height,
            "DEC_calc_total": anual["dec_calc"].sum(), "DEC_oficial_total": anual["dec_oficial"].sum()})
        if nome == "c_dur>=3min_sem_m3":
            anual_melhor = anual
    res = pl.DataFrame(linhas).with_columns(pl.col(pl.Float64).round(3))
    print(res)
    print("  Razão = calculado ÷ oficial (1 = igual). Spearman alto = a ordem dos conjuntos bate,")
    print("  que é o que o índice de vulnerabilidade precisa. Variante 'c' próxima de 1 apoia a hipótese do motivo 3.")
    if anual_melhor is not None:
        nomes = df.select("cod_conjunto", "nm_conjunto").unique()
        t = (anual_melhor.join(nomes, on="cod_conjunto")
                         .with_columns((pl.col("dec_calc") / pl.col("dec_oficial")).round(2).alias("razao_dec"))
                         .select("ano", "nm_conjunto", pl.col("dec_oficial").round(2), pl.col("dec_calc").round(2),
                                 "razao_dec", pl.col("fec_oficial").round(2), pl.col("fec_calc").round(2)))
        print("\nVariante c — 10 conjuntos com MAIOR DEC oficial por ano:")
        print(t.sort("dec_oficial", descending=True).head(10))
        zeros = t.filter((pl.col("dec_oficial") > 0) & (pl.col("dec_calc") == 0))
        print(f"Conjunto×ano com DEC oficial > 0 e NENHUMA interrupção nossa: {zeros.height} "
              f"{zeros['nm_conjunto'].unique().head(10).to_list()}")
        print("  (sinal de interrupção que o ETL 02 não localizou nesse conjunto)")
        print("Variante c — 10 conjuntos (com cálculo > 0) onde o cálculo MAIS se afasta do oficial:")
        print(t.filter((pl.col("dec_oficial") > 0) & (pl.col("dec_calc") > 0)).with_columns((pl.col("razao_dec").log()).abs().alias("_d"))
               .sort("_d", descending=True).drop("_d").head(10))


# ----------------------------------------------------------------------------- execução
def main():
    print(f"Origem: {ORIGEM}\nDestino: {DESTINO}\n")
    df = na_capital(ler_oficial())
    perfil(df)
    conferencia(df)
    df = df.select("cod_conjunto", "nm_conjunto", "nm_conjunto_aneel", "versao_bdgd", "frac_na_capital",
                   "ano", "periodo", "indicador", "valor").sort("cod_conjunto", "ano", "periodo", "indicador")
    DESTINO.mkdir(parents=True, exist_ok=True)
    df.write_parquet(DESTINO / "dec_fec_enelsp.parquet", compression="zstd")
    print(f"\nArquivo gravado: Energia/ANEEL/dec_fec_enelsp.parquet "
          f"({(DESTINO / 'dec_fec_enelsp.parquet').stat().st_size / 1e6:.2f} MB, {df.height:,} linhas)")
    print("Colunas:", df.columns)


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/etl_08_relatorio.txt"):
        main()
