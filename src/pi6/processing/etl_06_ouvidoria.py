# =============================================================================
# PI 6 — ETL 06: Ouvidoria ANEEL — reclamações da Enel SP na capital, 2018–2025
# Onde executar: Google Colab, depois da Seção 0. Nova seção 3.7 do notebook.
#
# Lê (somente leitura): PI6/Reclamação e Percepção/Aneel/ouvidoria-aneel-AAAA.csv
#   Filtro: SigAgente = ELETROPAULO (ou ENEL SP) e município = São Paulo (IBGE 3550308).
#   Opcionais, só para conferência: interrupcoes_enelsp_sp (ETL 02), inmet_diario (ETL 04).
# Grava (PI6_processado/Reclamacao-Percepcao/ANEEL/):
#   ouvidoria_enelsp_sp.parquet   1 linha por linha original (data, categoria, subcategoria,
#                                 tipologia, decisão, situação, quantidade)
#   ouvidoria_diaria_sp.parquet   1 linha por dia: totais e os temas ligados ao fornecimento
#   PI6_processado/_controle/etl_06_relatorio.txt
# A Ouvidoria só tem município: não dá para dividir por distrito. Nada vai ao R2.
# =============================================================================
import datetime as dt
import unicodedata

import polars as pl

from pi6.config import RAIZ, SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(14)
pl.Config.set_tbl_width_chars(200)
pl.Config.set_fmt_str_lengths(60)

DESTINO = SAIDA / "Reclamacao-Percepcao" / "ANEEL"
ANOS = range(2018, 2026)
AGENTE = r"ELETROPAULO|ENEL SP|ENEL DISTRIBUICAO SAO PAULO"
DIAS_PICO = ["2023-11-03", "2024-10-11", "2025-12-10"]


def sem_acento(s):
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().upper().strip() if s else s


def com_norm(df, col, alias):
    """Normaliza só os valores distintos (rápido) e junta de volta."""
    mapa = df.select(col).unique().drop_nulls().with_columns(
        pl.col(col).map_elements(sem_acento, return_dtype=pl.Utf8).alias(alias))
    return df.join(mapa, on=col, how="left")


def ler_csv(caminho):
    for enc in ("utf8", "latin1"):
        try:
            return pl.read_csv(caminho, separator=";", infer_schema_length=0, encoding=enc), enc
        except Exception:
            continue
    raise RuntimeError(f"não consegui ler {caminho}")


def pasta_origem():
    base = next((p for p in RAIZ.iterdir() if p.is_dir() and p.name.lower().startswith("reclama")), None)
    assert base is not None, "Pasta 'Reclamação e Percepção' não encontrada em PI6/"
    return base


# ----------------------------------------------------------------------------- leitura
def ler():
    partes, resumo = [], []
    arquivos = {int(p.stem[-4:]): p for p in pasta_origem().rglob("ouvidoria-aneel-*.csv") if p.stem[-4:].isdigit()}
    for ano in ANOS:
        arq = arquivos.get(ano)
        if arq is None:
            print(f"  ouvidoria-aneel-{ano}.csv: não encontrado")
            continue
        df, enc = ler_csv(arq)
        df = df.rename({c: c.lstrip("﻿").strip() for c in df.columns})
        df = com_norm(com_norm(df, "SigAgente", "_ag"), "NomMunicipio", "_mun")
        sub = df.filter(pl.col("_ag").str.contains(AGENTE) &
                        ((pl.col("CodigoMunicipio").str.strip_chars() == "3550308") | (pl.col("_mun") == "SAO PAULO")))
        for c, a in (("NomCategoria", "categoria"), ("NomSubCategoria", "subcategoria"),
                     ("NomTipologia", "tipologia"), ("NomDecisao", "decisao"), ("DscSituacao", "situacao")):
            sub = com_norm(sub, c, a)
        sub = sub.select(
            pl.col("DtCriacao").str.strip_chars().str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False).alias("data"),
            "categoria", "subcategoria", "tipologia", "decisao", "situacao",
            pl.col("NumQtdReclamacoesDia").str.strip_chars().str.replace(",", ".").cast(pl.Float64, strict=False)
              .alias("quantidade"),
            pl.lit(arq.name).alias("arquivo"))
        resumo.append({"arquivo": arq.name, "encoding": enc, "linhas": df.height, "linhas_capital": sub.height,
                       "datas_invalidas": sub["data"].null_count(), "qtd_vazia": sub["quantidade"].null_count(),
                       "quantidade": sub["quantidade"].sum()})
        partes.append(sub)
    print(pl.DataFrame(resumo))
    return pl.concat(partes, how="vertical_relaxed")


def marcar(df):
    return df.with_columns(
        (pl.col("categoria") == "RECLAMACOES").alias("eh_reclamacao"),
        (pl.col("subcategoria") == "QUALIDADE DO FORNECIMENTO").alias("tema_fornecimento"),
        (pl.col("tipologia") == "FALTA DE ENERGIA").alias("falta_energia"),
        pl.col("tipologia").str.contains("INTERRUP").fill_null(False).alias("interrupcoes_frequentes"),
        pl.col("tipologia").str.contains("RESSARCIMENTO").fill_null(False).alias("ressarcimento_danos"))


def diario(df):
    q = pl.col("quantidade")
    d = df.group_by("data").agg(
        q.sum().alias("qtd_total"),
        q.filter(pl.col("eh_reclamacao")).sum().alias("qtd_reclamacoes"),
        q.filter(pl.col("tema_fornecimento")).sum().alias("qtd_fornecimento"),
        q.filter(pl.col("falta_energia")).sum().alias("qtd_falta_energia"),
        q.filter(pl.col("falta_energia") & pl.col("eh_reclamacao")).sum().alias("qtd_falta_energia_reclamacao"),
        q.filter(pl.col("interrupcoes_frequentes")).sum().alias("qtd_interrupcoes_frequentes"),
        q.filter(pl.col("ressarcimento_danos")).sum().alias("qtd_ressarcimento_danos"))
    cal = pl.DataFrame({"data": pl.date_range(dt.date(ANOS.start, 1, 1), dt.date(ANOS.stop - 1, 12, 31), "1d", eager=True)})
    return cal.join(d, on="data", how="left").fill_null(0).with_columns(pl.col("data").dt.year().alias("ano"))


# ----------------------------------------------------------------------------- conferências
def conferencias(df, d):
    print(f"\n{'=' * 90}\nTOTAIS POR ANO (quantidade de manifestações)")
    print(d.group_by("ano").agg(pl.col("^qtd_.*$").sum()).sort("ano"))
    print("\nPor categoria (2018–2025):")
    print(df.group_by("categoria").agg(pl.col("quantidade").sum()).sort("quantidade", descending=True))
    print("Tipologias de 'Qualidade do Fornecimento':")
    print(df.filter(pl.col("tema_fornecimento")).group_by("tipologia", "categoria")
            .agg(pl.col("quantidade").sum()).sort("quantidade", descending=True).head(15))
    print(f"Período: {df['data'].min()} a {df['data'].max()} | linhas sem data: {df['data'].null_count()} | "
          f"dias sem nenhuma manifestação: {d.filter(pl.col('qtd_total') == 0).height}")

    print(f"\n{'=' * 90}\nCONFERÊNCIA POR DIA (NÃO é resultado final)")
    print("15 dias com MAIS manifestações de falta de energia:")
    print(d.sort("qtd_falta_energia", descending=True).select("data", "qtd_falta_energia", "qtd_fornecimento",
                                                                "qtd_ressarcimento_danos", "qtd_total").head(15))
    janela = [dt.date.fromisoformat(x) + dt.timedelta(days=k) for x in DIAS_PICO for k in range(-1, 8)]
    print("Dias de pico de CHI: véspera até 7 dias depois (as reclamações chegam depois do evento?)")
    v = d.filter(pl.col("data").is_in(janela)).select("data", "qtd_falta_energia", "qtd_fornecimento",
                                                       "qtd_ressarcimento_danos")
    print(v.sort("data"))
    base = d.select(pl.col("qtd_falta_energia").median()).item()
    print(f"Mediana diária de falta de energia em todo o período: {base:.1f}")

    arq_c = SAIDA / "Energia/ANEEL/interrupcoes_enelsp_sp.parquet"
    if arq_c.exists():
        chi = (pl.scan_parquet(arq_c).group_by(pl.col("dt_inicio").dt.date().alias("data"))
                 .agg((pl.col("chi").sum() / 1e6).alias("chi_milhoes")).collect())
        j = d.join(chi, on="data", how="left").with_columns(pl.col("chi_milhoes").fill_null(0)).sort("data")
        print("\nSpearman: falta de energia na Ouvidoria × CHI de dias antes (defasagem em dias)")
        for k in range(0, 8):
            r = j.select(pl.corr(pl.col("qtd_falta_energia"), pl.col("chi_milhoes").shift(k), method="spearman")).item()
            print(f"  CHI de {k} dia(s) antes: {r:.2f}")
        sem = (j.with_columns(pl.col("data").dt.truncate("1w").alias("semana")).group_by("semana")
                 .agg(pl.col("qtd_falta_energia").sum(), pl.col("chi_milhoes").sum()))
        r = sem.select(pl.corr("qtd_falta_energia", "chi_milhoes", method="spearman")).item()
        print(f"  Por semana (soma da semana): {r:.2f}")


# ----------------------------------------------------------------------------- execução
def main():
    print(f"Destino: {DESTINO}\n")
    df = marcar(ler())
    d = diario(df.drop_nulls("data"))
    conferencias(df, d)
    DESTINO.mkdir(parents=True, exist_ok=True)
    df.write_parquet(DESTINO / "ouvidoria_enelsp_sp.parquet", compression="zstd")
    d.write_parquet(DESTINO / "ouvidoria_diaria_sp.parquet", compression="zstd")
    print("\nArquivos gravados:")
    for f in ("ouvidoria_enelsp_sp.parquet", "ouvidoria_diaria_sp.parquet"):
        print(f"  Reclamacao-Percepcao/ANEEL/{f} ({(DESTINO / f).stat().st_size / 1e6:.2f} MB)")
    print("Colunas (linhas):", df.columns)
    print("Colunas (diário):", d.columns)


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/etl_06_relatorio.txt"):
        main()
