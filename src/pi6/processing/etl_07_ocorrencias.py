# =============================================================================
# PI 6 — ETL 07: ocorrências emergenciais da ANEEL — Enel SP na capital, 2018–2025
# Onde executar: Google Colab, depois da Seção 0 e dos ETLs 01 e 02. Nova seção 3.8 do notebook.
#
# O que é: cada linha da ANEEL é um atendimento de emergência (equipe enviada a campo),
# com os tempos de PREPARO (da reclamação até a equipe sair), DESLOCAMENTO e EXECUÇÃO.
# Serve para medir a capacidade de resposta da Enel nos dias de evento extremo.
#
# Lê (somente leitura):
#   PI6/Energia/Aneel/Ocorrencias/ocorrencias-emergenciais-rede-distribuicao-AAAA.parquet (2018–2025)
#   PI6_processado/Energia/ANEEL/conjuntos_enelsp.parquet   (ETL 01: conjuntos e % na capital)
#   PI6_processado/Energia/ANEEL/conjunto_distrito.parquet  (ETL 01: ponte 3, só para conferência)
#   Opcional: PI6_processado/Energia/ANEEL/interrupcoes_enelsp_sp.parquet (ETL 02, conferência)
#
# Regra de entrada (Enel = NomAgente contém ELETROPAULO):
#   1. CodIBGE = 3550308                                  -> metodo_local = "ibge"
#   2. CodIBGE válido de outro município                  -> fica de fora
#   3. CodIBGE inválido (2018 vem todo como -3): conjunto
#      da versão do ano com >= 50% da área na capital     -> metodo_local = "conjunto"
#   A regra 3 é testada contra a regra 1 em 2019+ (seção "TESTE DA REGRA 3" do relatório).
#
# Grava (PI6_processado/Energia/ANEEL/):
#   ocorrencias_enelsp_sp.parquet   1 linha por ocorrência (sem ratear por distrito)
#   ocorrencias_diaria_sp.parquet   1 linha por dia (calendário completo): volume e tempos
#   PI6_processado/_controle/etl_07_relatorio.txt
# Tempos (Mda*) assumidos em MINUTOS — conferido no relatório contra Fim − Início.
# Nada vai ao R2.
# =============================================================================
import datetime as dt
import unicodedata

import polars as pl
import pyarrow.parquet as pq

from pi6.config import RAIZ, SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(14)
pl.Config.set_tbl_width_chars(200)
pl.Config.set_fmt_str_lengths(60)

DESTINO = SAIDA / "Energia" / "ANEEL"
ANOS = range(2018, 2026)
VIGENCIA = {2019: (2018, 2019), 2021: (2020, 2025)}       # a mesma regra dos ETLs 01, 01b e 02
IBGE_SP = 3550308
FRAC_MIN_CAPITAL = 0.5
TEMPO_MAX_MIN = 30 * 24 * 60                              # acima de 30 dias = suspeito
DIAS_PICO = ["2023-11-03", "2024-10-11", "2025-12-10"]
MARCADORES = {                                            # os mesmos do ETL 02
    "causa_arvore":        pl.col("causa_detalhe").str.contains("ARVORE|VEGETA"),
    "causa_vento":         pl.col("causa_detalhe").str.contains("VENTO"),
    "causa_descarga":      pl.col("causa_detalhe").str.contains("DESCARGA"),
    "causa_animais":       pl.col("causa_detalhe").str.contains("ANIMA"),
    "causa_meio_ambiente": pl.col("causa_grupo") == "MEIO AMBIENTE",
}
TEMPOS = ["tempo_preparo_min", "tempo_deslocamento_min", "tempo_execucao_min", "tempo_total_min"]


def sem_acento(s):
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode() if s else s


def partes_causa(txt):
    """Mesma lógica do ETL 02: 'INTERNA - NAO PROGRAMADA - MEIO AMBIENTE - VENTO' -> 4 partes."""
    if not txt:
        return [None, None, None, None]
    t = sem_acento(txt).upper().strip()
    p = [x.strip() for x in (t.split(";") if ";" in t else t.split(" - "))]
    p = (p + [None] * 4)[:4]
    if p[1]:
        p[1] = p[1].replace("PROGAMADA", "PROGRAMADA")
    return [x if x else None for x in p]


def versao_do_ano(ano):
    return next((v for v, (i, f) in VIGENCIA.items() if i <= ano <= f), None)


def ler_colunas(arq, colunas):
    """Lê só as colunas pedidas via pyarrow: o arquivo tem geometria (geoarrow.wkb), que o Polars do Colab não abre."""
    return pl.from_arrow(pq.read_table(arq, columns=colunas))


# ----------------------------------------------------------------------------- leitura
def como_numero(lf, col, dtype):
    """2018 vem tudo em texto com vírgula decimal; 2019+ já vem tipado."""
    if lf.collect_schema()[col] == pl.Utf8:
        return pl.col(col).str.strip_chars().str.replace(",", ".").cast(dtype, strict=False)
    return pl.col(col).cast(dtype, strict=False)


def como_datahora(lf, col):
    if lf.collect_schema()[col] == pl.Utf8:
        return pl.col(col).str.strip_chars().str.slice(0, 19).str.to_datetime("%Y-%m-%d %H:%M:%S", strict=False)
    return pl.col(col).cast(pl.Datetime("us"))


def ler_ano(arq, ano):
    lf = pl.scan_parquet(arq).filter(pl.col("NomAgente").str.to_uppercase().str.contains("ELETROPAULO"))
    return lf.select(
        pl.lit(ano, pl.Int32).alias("ano"),
        pl.col("NumOcorrencia").cast(pl.Utf8).str.strip_chars().alias("num_ocorrencia"),
        como_numero(lf, "IdeConjUndConsumidoras", pl.Int64).cast(pl.Utf8).alias("cod_conjunto"),
        como_datahora(lf, "DthInicioOcorrenciaAberta").alias("dt_inicio"),
        como_datahora(lf, "DthFimOcorrenciaAberta").alias("dt_fim"),
        pl.col("DscCanalAtendimento").cast(pl.Utf8).str.strip_chars().alias("canal"),
        pl.col("DscOcorrenciaAberta").cast(pl.Utf8).str.strip_chars().alias("descricao"),
        pl.col("DscNumInterrupcao").cast(pl.Utf8).str.strip_chars().alias("num_interrupcao"),
        pl.col("NumVeiculo").cast(pl.Utf8).str.strip_chars().alias("num_veiculo"),
        como_numero(lf, "CodIBGE", pl.Int64).alias("cod_ibge"),
        como_numero(lf, "MdaPreparo", pl.Float64).alias("tempo_preparo_min"),
        como_numero(lf, "MdaDeslocamento", pl.Float64).alias("tempo_deslocamento_min"),
        como_numero(lf, "MdaExecucao", pl.Float64).alias("tempo_execucao_min"),
    ).collect()


def capital_por_conjunto():
    c = ler_colunas(DESTINO / "conjuntos_enelsp.parquet", ["cod_conjunto", "versao_bdgd", "frac_na_capital"])
    return c.with_columns(pl.col("cod_conjunto").cast(pl.Utf8), pl.col("versao_bdgd").cast(pl.Int32))


def ler():
    pasta = RAIZ / "Energia" / "Aneel" / "Ocorrencias"
    assert pasta.exists(), f"Pasta não encontrada: {pasta}"
    arquivos = {int(p.stem[-4:]): p for p in pasta.glob("ocorrencias-emergenciais-rede-distribuicao-*.parquet")
                if p.stem[-4:].isdigit()}
    conj = capital_por_conjunto()
    partes, resumo = [], []
    for ano in ANOS:
        arq = arquivos.get(ano)
        if arq is None:
            print(f"  {ano}: arquivo não encontrado")
            continue
        df = ler_ano(arq, ano).with_columns(pl.lit(versao_do_ano(ano), pl.Int32).alias("versao_bdgd"))
        df = df.join(conj, on=["cod_conjunto", "versao_bdgd"], how="left")
        ibge_ok = pl.col("cod_ibge").is_between(1_000_000, 9_999_999)
        df = df.with_columns(
            pl.when(pl.col("cod_ibge") == IBGE_SP).then(pl.lit("ibge"))
              .when(ibge_ok).then(pl.lit("fora"))
              .when(pl.col("frac_na_capital") >= FRAC_MIN_CAPITAL).then(pl.lit("conjunto"))
              .otherwise(pl.lit("fora_ou_desconhecido")).alias("metodo_local"))
        resumo.append({"ano": ano, "enel_total": df.height,
                       "ibge_invalido": df.filter(~ibge_ok.fill_null(False)).height,
                       "capital_ibge": df.filter(pl.col("metodo_local") == "ibge").height,
                       "capital_conjunto": df.filter(pl.col("metodo_local") == "conjunto").height,
                       "fora": df.filter(pl.col("metodo_local").str.starts_with("fora")).height,
                       "conjunto_fora_bdgd": df.filter(pl.col("frac_na_capital").is_null()).height})
        partes.append(df)
        print(f"  {ano}: {df.height:,} registros da Enel lidos")
    tudo = pl.concat(partes, how="vertical_relaxed")
    print("\nVolumes por ano (Enel SP, todos os municípios):")
    print(pl.DataFrame(resumo))
    return tudo


# ----------------------------------------------------------------------------- campos derivados
def derivar(df):
    causas = df.select("descricao").unique()
    p = [partes_causa(c) for c in causas["descricao"].to_list()]
    causas = causas.with_columns(*[pl.Series(nome, [x[i] for x in p], dtype=pl.Utf8) for i, nome in
                                   enumerate(("causa_origem", "causa_tipo", "causa_grupo", "causa_detalhe"))])
    t = pl.col
    return df.join(causas, on="descricao", how="left").with_columns(
        (t("tempo_preparo_min") + t("tempo_deslocamento_min") + t("tempo_execucao_min")).alias("tempo_total_min"),
        ((t("dt_fim") - t("dt_inicio")).dt.total_seconds() / 60).alias("duracao_min"),
    ).with_columns(
        (pl.any_horizontal([t(c) < 0 for c in TEMPOS] + [t("duracao_min") < 0])
         | (t("tempo_total_min") > TEMPO_MAX_MIN) | t("tempo_total_min").is_null()).fill_null(True)
          .alias("tempo_suspeito"),
        *[expr.fill_null(False).alias(nome) for nome, expr in MARCADORES.items()],
    )


def diario(df):
    ok = ~pl.col("tempo_suspeito")
    d = df.group_by(pl.col("dt_inicio").dt.date().alias("data")).agg(
        pl.len().alias("qtd_ocorrencias"),
        pl.col("causa_meio_ambiente").sum().alias("qtd_meio_ambiente"),
        pl.col("causa_arvore").sum().alias("qtd_arvore"),
        pl.col("num_veiculo").n_unique().alias("veiculos_distintos"),
        *[pl.col(c).filter(ok).median().alias(f"mediana_{c}") for c in TEMPOS],
        pl.col("tempo_total_min").filter(ok).quantile(0.9).alias("p90_tempo_total_min"))
    cal = pl.DataFrame({"data": pl.date_range(dt.date(ANOS.start, 1, 1), dt.date(ANOS.stop - 1, 12, 31), "1d",
                                              eager=True)})
    contagens = ["qtd_ocorrencias", "qtd_meio_ambiente", "qtd_arvore", "veiculos_distintos"]
    return (cal.join(d, on="data", how="left")
               .with_columns(*[pl.col(c).fill_null(0) for c in contagens], pl.col("data").dt.year().alias("ano")))


# ----------------------------------------------------------------------------- conferências
def teste_regra_conjunto(tudo):
    """Em 2019+ o CodIBGE é válido: mede se a regra do conjunto (usada em 2018) acerta."""
    t = tudo.filter((pl.col("ano") >= 2019) & pl.col("cod_ibge").is_between(1_000_000, 9_999_999))
    if t.is_empty():
        print("  (sem anos com CodIBGE válido)")
        return
    t = t.with_columns((pl.col("cod_ibge") == IBGE_SP).alias("real"),
                       (pl.col("frac_na_capital") >= FRAC_MIN_CAPITAL).fill_null(False).alias("regra"))
    vp = t.filter(pl.col("real") & pl.col("regra")).height
    fp = t.filter(~pl.col("real") & pl.col("regra")).height
    fn = t.filter(pl.col("real") & ~pl.col("regra")).height
    print(f"  Capital pelo IBGE: {vp + fn:,} | pela regra do conjunto: {vp + fp:,}")
    print(f"  Acertos: {vp:,} | entram sem ser da capital: {fp:,} ({fp / max(vp + fp, 1):.1%}) | "
          f"da capital que a regra perde: {fn:,} ({fn / max(vp + fn, 1):.1%})")
    print(f"  Volume pela regra / volume real: {(vp + fp) / max(vp + fn, 1):.3f}  (perto de 1 = 2018 comparável)")


def conferencias(tudo, df, d):
    print(f"\n{'=' * 90}\nTESTE DA REGRA 3 (conjunto ≥ {FRAC_MIN_CAPITAL:.0%} na capital) contra o CodIBGE, 2019+")
    teste_regra_conjunto(tudo)

    print(f"\n{'=' * 90}\nCAPITAL — POR ANO")
    print(df.group_by("ano").agg(
        pl.len().alias("ocorrencias"),
        pl.col("metodo_local").eq("conjunto").sum().alias("pela_regra_conjunto"),
        pl.col("tempo_suspeito").mean().round(3).alias("%_tempo_suspeito"),
        pl.col("causa_meio_ambiente").mean().round(3).alias("%_meio_ambiente"),
        *[pl.col(c).filter(~pl.col("tempo_suspeito")).median().round(1).alias(c.replace("tempo_", "med_"))
          for c in TEMPOS]).sort("ano"))
    print("Medianas em minutos, sem os registros com tempo suspeito.")
    print("\nUnidade dos tempos: tempo_total (soma Mda*) ÷ duração (Fim − Início), mediana por ano")
    print(df.filter(~pl.col("tempo_suspeito") & (pl.col("duracao_min") > 0)).group_by("ano")
            .agg((pl.col("tempo_total_min") / pl.col("duracao_min")).median().round(3).alias("razao_mediana"),
                 (pl.col("tempo_total_min") <= pl.col("duracao_min") * 1.05).mean().round(3)
                 .alias("%_total<=duracao")).sort("ano"))
    print("  Razão perto de 1 = Mda* em minutos e cobrindo a ocorrência inteira. Muito longe de 1 = revisar.")

    print("\nCanais de atendimento (capital, 2018–2025):")
    print(df.group_by("canal").len().sort("len", descending=True).head(10))
    print("Grupos de causa (capital):")
    print(df.group_by("causa_grupo").len().with_columns((pl.col("len") / pl.col("len").sum()).round(3)
                                                       .alias("parte")).sort("len", descending=True).head(12))
    print(f"num_ocorrencia repetido no mesmo ano (capital, depois de tirar duplicatas exatas): "
          f"{df.height - df.unique(['ano', 'num_ocorrencia']).height:,}")

    print(f"\n{'=' * 90}\nCONFERÊNCIA POR DIA (NÃO é resultado final)")
    print("15 dias com MAIS ocorrências na capital:")
    print(d.sort("qtd_ocorrencias", descending=True).select(
        "data", "qtd_ocorrencias", "qtd_meio_ambiente", "veiculos_distintos", "mediana_tempo_preparo_min",
        "mediana_tempo_total_min", "p90_tempo_total_min").head(15))
    janela = [dt.date.fromisoformat(x) + dt.timedelta(days=k) for x in DIAS_PICO for k in range(-1, 6)]
    print("Dias de pico de CHI (véspera até 5 dias depois):")
    print(d.filter(pl.col("data").is_in(janela)).select(
        "data", "qtd_ocorrencias", "veiculos_distintos", "mediana_tempo_preparo_min",
        "mediana_tempo_total_min", "p90_tempo_total_min").sort("data"))
    normal = d.filter(pl.col("qtd_ocorrencias") > 0)
    print(f"Dia típico (mediana dos dias): {normal['qtd_ocorrencias'].median():.0f} ocorrências, "
          f"{normal['veiculos_distintos'].median():.0f} veículos, tempo total mediano "
          f"{normal['mediana_tempo_total_min'].median():.0f} min")

    arq_i = DESTINO / "interrupcoes_enelsp_sp.parquet"
    if arq_i.exists():
        inter = pl.read_parquet(arq_i, columns=["ano", "num_ordem", "dt_inicio", "chi"])
        print(f"\n{'=' * 90}\nLIGAÇÃO COM AS INTERRUPÇÕES (ETL 02)")
        chave = inter.select(pl.col("ano").cast(pl.Int32), pl.col("num_ordem").cast(pl.Utf8).str.strip_chars()
                             .alias("num_interrupcao")).unique().with_columns(pl.lit(True).alias("_achou"))
        lig = df.join(chave, on=["ano", "num_interrupcao"], how="left")
        print(lig.group_by("ano").agg(pl.col("_achou").fill_null(False).mean().round(3)
                                      .alias("%_DscNumInterrupcao_igual_num_ordem")).sort("ano"))
        print("  Se a % for alta, dá para ligar ocorrência → interrupção (alimentador). Se baixa, fica por conjunto.")
        chi = (inter.group_by(pl.col("dt_inicio").dt.date().alias("data"))
                    .agg((pl.col("chi").sum() / 1e6).alias("chi_milhoes")))
        j = d.join(chi, on="data", how="left").with_columns(pl.col("chi_milhoes").fill_null(0))
        print("Spearman diário com o CHI do mesmo dia:")
        for c in ("qtd_ocorrencias", "veiculos_distintos", "mediana_tempo_preparo_min", "mediana_tempo_total_min"):
            r = j.drop_nulls(c).select(pl.corr(c, "chi_milhoes", method="spearman")).item()
            print(f"  {c}: {r:.2f}")
        corte = j["chi_milhoes"].quantile(0.95)
        print(f"Dias com CHI no top 5% (≥ {corte:.2f} mi) × demais dias (medianas):")
        print(j.with_columns((pl.col("chi_milhoes") >= corte).alias("dia_critico")).group_by("dia_critico").agg(
            pl.len().alias("dias"), pl.col("qtd_ocorrencias").median(), pl.col("veiculos_distintos").median(),
            pl.col("mediana_tempo_preparo_min").median().round(0), pl.col("mediana_tempo_total_min").median().round(0))
              .sort("dia_critico"))

    arq_p = DESTINO / "conjunto_distrito.parquet"
    if arq_p.exists():
        ponte = pl.read_parquet(arq_p, columns=["versao_bdgd", "cod_conjunto", "nm_distrito", "frac_do_conjunto"])
        ponte = ponte.with_columns(pl.col("versao_bdgd").cast(pl.Int32), pl.col("cod_conjunto").cast(pl.Utf8),
                                   (pl.col("frac_do_conjunto") / pl.col("frac_do_conjunto").sum()
                                    .over("versao_bdgd", "cod_conjunto")).alias("peso"))
        r = (df.filter(~pl.col("tempo_suspeito")).join(ponte, on=["versao_bdgd", "cod_conjunto"])
               .group_by("nm_distrito").agg((pl.col("peso")).sum().round(0).alias("ocorrencias_rateadas"),
                                            ((pl.col("tempo_preparo_min") * pl.col("peso")).sum() / pl.col("peso").sum())
                                            .round(0).alias("preparo_medio_min"))
               .sort("preparo_medio_min", descending=True))
        print(f"\n{'=' * 90}\nPOR DISTRITO (rateio por área do conjunto, só conferência — NÃO é resultado final)")
        print("10 distritos com maior tempo médio de preparo:")
        print(r.head(10))
        print("10 com menor:")
        print(r.tail(10))
        print(f"Ocorrências da capital sem conjunto na ponte: "
              f"{df.join(ponte.select('versao_bdgd', 'cod_conjunto').unique(), on=['versao_bdgd', 'cod_conjunto'], how='anti').height:,}")


# ----------------------------------------------------------------------------- execução
def main():
    print(f"Destino: {DESTINO}\n")
    bruto = ler()
    tudo = bruto.unique(maintain_order=True)
    print(f"Duplicatas exatas removidas (Enel, todos os municípios): {bruto.height - tudo.height:,}")
    df = derivar(tudo.filter(pl.col("metodo_local").is_in(["ibge", "conjunto"])))
    d = diario(df.drop_nulls("dt_inicio"))
    conferencias(tudo, df, d)
    df = df.select("ano", "versao_bdgd", "num_ocorrencia", "cod_conjunto", "dt_inicio", "dt_fim", "canal",
                   "descricao", "causa_origem", "causa_tipo", "causa_grupo", "causa_detalhe", "num_interrupcao",
                   "num_veiculo", "cod_ibge", "metodo_local", "frac_na_capital", *TEMPOS, "duracao_min",
                   "tempo_suspeito", *MARCADORES.keys())
    DESTINO.mkdir(parents=True, exist_ok=True)
    df.write_parquet(DESTINO / "ocorrencias_enelsp_sp.parquet", compression="zstd")
    d.write_parquet(DESTINO / "ocorrencias_diaria_sp.parquet", compression="zstd")
    print("\nArquivos gravados:")
    for f in ("ocorrencias_enelsp_sp.parquet", "ocorrencias_diaria_sp.parquet"):
        print(f"  Energia/ANEEL/{f} ({(DESTINO / f).stat().st_size / 1e6:.2f} MB)")
    print(f"Linhas: {df.height:,} | colunas: {df.columns}")
    print("Colunas (diário):", d.columns)


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/etl_07_relatorio.txt"):
        main()
