# =============================================================================
# PI 6 — ETL 04: INMET — chuva e vento por hora nas estações da capital (2018–2025)
# Onde executar: Google Colab, depois da Seção 0 (montar o Drive). Nova seção 3.5 do notebook.
#
# Lê (somente leitura): PI6/Clima/INMET/AAAA.zip (2018–2025), só as estações
#   A701 (São Paulo – Mirante de Santana) e A771 (São Paulo – Interlagos).
# Grava (PI6_processado/Clima/INMET/):
#   inmet_horario_sp.parquet  1 linha por estação × hora, em HORA LOCAL (America/Sao_Paulo)
#   inmet_diario_sp.parquet   1 linha por estação × dia local + linha "CIDADE" (maior valor
#                             entre as duas estações)
#   ../../_controle/etl_04_relatorio.txt
# Conferência extra (se o ETL 02 já rodou): CHI diário × chuva e rajada. Nada vai ao R2.
# =============================================================================
import io
import unicodedata
import zipfile
from pathlib import Path

import polars as pl

from pi6.config import RAIZ, SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(16)
pl.Config.set_tbl_width_chars(200)

DESTINO = SAIDA / "Clima" / "INMET"

ANOS = range(2018, 2026)
ESTACOES = {"A701": "SAO PAULO - MIRANTE", "A771": "SAO PAULO - INTERLAGOS"}
FUSO = "America/Sao_Paulo"
DIAS_PICO = ["2023-11-03", "2024-10-11", "2025-12-10"]   # piores dias de CHI no ETL 02

# coluna de saída -> pedaços do nome original (sem acento, maiúsculas) que a identificam
COLUNAS = {
    "chuva_mm":       ["PRECIPITACAO TOTAL"],
    "rajada_ms":      ["RAJADA"],
    "vento_ms":       ["VENTO, VELOCIDADE"],
    "vento_dir_graus": ["VENTO, DIRECAO"],
    "temperatura_c":  ["BULBO SECO"],
    "umidade_pct":    ["UMIDADE RELATIVA DO AR, HORARIA"],
    "pressao_mb":     ["PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO"],
}


def sem_acento(s):
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().upper().strip()


def ler_csv_inmet(dados: bytes, estacao: str, nome: str):
    texto = dados.decode("latin-1")
    linhas = texto.splitlines()
    # 8 linhas de metadados (uma delas é "DATA DE FUNDACAO"); o cabeçalho é a linha "Data;Hora..."
    i_cab = next(i for i, l in enumerate(linhas[:20])
                 if sem_acento(l).startswith("DATA") and "HORA" in sem_acento(l))
    df = pl.read_csv(io.StringIO("\n".join(linhas[i_cab:])), separator=";", infer_schema_length=0,
                     truncate_ragged_lines=True)
    nomes = {c: sem_acento(c) for c in df.columns}
    col_data = next(c for c, n in nomes.items() if n.startswith("DATA"))
    col_hora = next(c for c, n in nomes.items() if n.startswith("HORA"))
    sel = [pl.col(col_data).alias("data_txt"), pl.col(col_hora).alias("hora_txt")]
    faltam = []
    for saida, chaves in COLUNAS.items():
        c = next((c for c, n in nomes.items() if all(k in n for k in chaves)), None)
        if c is None:
            faltam.append(saida)
            sel.append(pl.lit(None, dtype=pl.Utf8).alias(saida))
        else:
            sel.append(pl.col(c).alias(saida))
    df = df.select(sel)

    num = lambda c: (pl.col(c).str.strip_chars().str.replace(",", ".")
                     .cast(pl.Float64, strict=False))
    df = (df.with_columns(
            pl.col("data_txt").str.strip_chars().str.replace_all("/", "-").alias("data_txt"),
            pl.col("hora_txt").str.replace_all(r"\D", "").str.slice(0, 4).str.pad_end(4, "0").alias("hora_txt"),
            *[num(c) for c in COLUNAS])
          .with_columns(*[pl.when(pl.col(c) <= -9999).then(None).otherwise(pl.col(c)).alias(c) for c in COLUNAS])
          .with_columns(
            (pl.col("data_txt") + " " + pl.col("hora_txt").str.slice(0, 2) + ":" + pl.col("hora_txt").str.slice(2, 2))
              .str.to_datetime("%Y-%m-%d %H:%M", strict=False).alias("dt_utc"))
          .filter(pl.col("dt_utc").is_not_null())
          .with_columns(
            pl.col("dt_utc").dt.replace_time_zone("UTC").dt.convert_time_zone(FUSO)
              .dt.replace_time_zone(None).alias("dt_local"),
            pl.lit(estacao).alias("estacao"), pl.lit(nome).alias("arquivo"))
          .drop("data_txt", "hora_txt"))
    return df, faltam


def ler_ano(zip_path: Path):
    partes = []
    with zipfile.ZipFile(zip_path) as z:
        for info in z.infolist():
            base = Path(info.filename).name
            for cod in ESTACOES:
                if f"_{cod}_" in base.upper() and base.upper().endswith(".CSV"):
                    df, faltam = ler_csv_inmet(z.read(info), cod, base)
                    print(f"  {zip_path.name}: {base} -> {df.height:,} horas"
                          + (f" | colunas não encontradas: {faltam}" if faltam else ""))
                    partes.append(df)
    return partes


# ----------------------------------------------------------------------------- diário
def diario(h: pl.DataFrame) -> pl.DataFrame:
    h = h.with_columns(pl.col("dt_local").dt.date().alias("data"))
    est = (h.group_by("estacao", "data").agg(
               pl.col("chuva_mm").sum().alias("chuva_total_mm"),
               pl.col("chuva_mm").max().alias("chuva_max_1h_mm"),
               pl.col("rajada_ms").max().alias("rajada_max_ms"),
               pl.col("vento_ms").max().alias("vento_max_ms"),
               pl.col("temperatura_c").max().alias("temp_max_c"),
               pl.col("temperatura_c").min().alias("temp_min_c"),
               pl.col("chuva_mm").is_not_null().sum().alias("horas_com_chuva_medida"),
               pl.col("rajada_ms").is_not_null().sum().alias("horas_com_rajada_medida"))
             .with_columns(
               pl.when(pl.col("horas_com_chuva_medida") == 0).then(None)
                 .otherwise(pl.col("chuva_total_mm")).alias("chuva_total_mm"),
               (pl.col("horas_com_chuva_medida") >= 20).alias("dia_completo")))
    # "CIDADE": maior valor entre as duas estações (o pior caso medido na cidade)
    cid = (est.group_by("data").agg(
               pl.col("chuva_total_mm").max(), pl.col("chuva_max_1h_mm").max(),
               pl.col("rajada_max_ms").max(), pl.col("vento_max_ms").max(),
               pl.col("temp_max_c").max(), pl.col("temp_min_c").min(),
               pl.col("horas_com_chuva_medida").max(), pl.col("horas_com_rajada_medida").max(),
               pl.col("dia_completo").any(), pl.col("estacao").n_unique().alias("n_estacoes"))
             .with_columns(pl.lit("CIDADE").alias("estacao")))
    est = est.with_columns(pl.lit(1, dtype=pl.UInt32).alias("n_estacoes"))
    return (pl.concat([est, cid.select(est.columns)], how="vertical_relaxed")
              .with_columns(pl.col("data").dt.year().alias("ano"))
              .sort("estacao", "data"))


# ----------------------------------------------------------------------------- conferências
def conferencias(h, d):
    print(f"\n{'=' * 90}\nCOBERTURA POR ESTAÇÃO E ANO (horas; ausentes por variável)")
    h = h.with_columns(pl.col("dt_local").dt.year().alias("ano"))
    print(h.group_by("estacao", "ano").agg(
            pl.len().alias("horas"), pl.col("dt_local").min().alias("inicio"), pl.col("dt_local").max().alias("fim"),
            *[pl.col(c).is_null().mean().round(3).alias(f"%aus_{c.split('_')[0]}") for c in
              ("chuva_mm", "rajada_ms", "vento_ms", "temperatura_c")])
          .sort("estacao", "ano"))

    print(f"\n{'=' * 90}\nFAIXAS DE VALORES (conferir se são plausíveis)")
    print(h.group_by("estacao").agg(
            pl.col("chuva_mm").min().alias("chuva_min"), pl.col("chuva_mm").max().alias("chuva_max_1h"),
            pl.col("rajada_ms").max().alias("rajada_max"), (pl.col("rajada_ms") > 40).sum().alias("rajadas_>40"),
            pl.col("vento_ms").max().alias("vento_max"), pl.col("temperatura_c").min().alias("temp_min"),
            pl.col("temperatura_c").max().alias("temp_max"), (pl.col("chuva_mm") < 0).sum().alias("chuva_neg"))
          .sort("estacao"))
    cid = d.filter(pl.col("estacao") == "CIDADE")
    print("\nChuva anual por estação (mm, só dias completos):")
    print(d.filter(pl.col("dia_completo")).group_by("ano", "estacao").agg(pl.col("chuva_total_mm").sum().round(0))
           .pivot(on="estacao", index="ano", values="chuva_total_mm").sort("ano"))

    cols = ["data", "chuva_total_mm", "chuva_max_1h_mm", "rajada_max_ms", "n_estacoes"]
    print("\n10 dias com MAIS chuva (cidade):")
    print(cid.sort("chuva_total_mm", descending=True, nulls_last=True).select(cols).head(10))
    print("10 dias com MAIOR rajada (cidade):")
    print(cid.sort("rajada_max_ms", descending=True, nulls_last=True).select(cols).head(10))

    print(f"\n{'=' * 90}\nDIAS DE PICO DE INTERRUPÇÃO (ETL 02): véspera, dia e dia seguinte")
    datas = pl.DataFrame({"pico": DIAS_PICO}).with_columns(pl.col("pico").str.to_date())
    datas = pl.concat([datas.with_columns((pl.col("pico") + pl.duration(days=k)).alias("data"), pl.lit(k).alias("rel"))
                       for k in (-1, 0, 1)])
    print(datas.join(d, on="data").select("pico", "rel", "estacao", "chuva_total_mm", "chuva_max_1h_mm",
                                          "rajada_max_ms", "vento_max_ms")
               .sort("pico", "rel", "estacao"))
    q = cid.select(pl.col("rajada_max_ms").quantile(0.99).alias("rajada_p99"),
                   pl.col("chuva_total_mm").quantile(0.99).alias("chuva_p99"))
    print(f"Referência: percentil 99 dos dias (cidade) — rajada {q['rajada_p99'][0]:.1f} m/s | "
          f"chuva {q['chuva_p99'][0]:.1f} mm")


def faixa(col, limites, rotulos):
    """Faixas sem depender de pl.cut (muda de nome entre versões do Polars)."""
    e = pl.when(pl.col(col).is_null()).then(pl.lit("sem dado"))
    for lim, rot in zip(limites, rotulos):
        e = e.when(pl.col(col) < lim).then(pl.lit(rot))
    return e.otherwise(pl.lit(rotulos[-1]))


def cruzamento_chi(d):
    arq = SAIDA / "Energia/ANEEL/interrupcoes_enelsp_sp.parquet"
    if not arq.exists():
        print("\n(interrupcoes_enelsp_sp.parquet não encontrado — cruzamento com o CHI pulado)")
        return
    print(f"\n{'=' * 90}\nCONFERÊNCIA: CHI diário × clima (todas as interrupções da capital; NÃO é resultado final)")
    chi = (pl.scan_parquet(arq).group_by(pl.col("dt_inicio").dt.date().alias("data"))
             .agg((pl.col("chi").sum() / 1e6).alias("chi_milhoes"), pl.len().alias("registros")).collect())
    j = d.filter(pl.col("estacao") == "CIDADE").join(chi, on="data", how="inner")
    print("15 dias de MAIOR CHI e o clima no mesmo dia:")
    print(j.sort("chi_milhoes", descending=True).select("data", "chi_milhoes", "registros", "chuva_total_mm",
                                                         "chuva_max_1h_mm", "rajada_max_ms").head(15))
    faixas = (j.with_columns(faixa("rajada_max_ms", [10, 15, 20], ["a) <10", "b) 10–15", "c) 15–20", "d) ≥20"])
                               .alias("faixa_rajada"))
               .group_by("faixa_rajada").agg(pl.len().alias("dias"), pl.col("chi_milhoes").mean().round(3).alias("chi_medio"),
                                             pl.col("chi_milhoes").median().round(3).alias("chi_mediano"))
               .sort("faixa_rajada"))
    print("\nCHI diário por faixa de rajada máxima (m/s):")
    print(faixas)
    faixas_c = (j.with_columns(faixa("chuva_total_mm", [1, 10, 30, 50], ["a) <1", "b) 1–10", "c) 10–30", "d) 30–50", "e) ≥50"])
                                 .alias("faixa_chuva"))
                 .group_by("faixa_chuva").agg(pl.len().alias("dias"), pl.col("chi_milhoes").mean().round(3).alias("chi_medio"),
                                              pl.col("chi_milhoes").median().round(3).alias("chi_mediano"))
                 .sort("faixa_chuva"))
    print("\nCHI diário por faixa de chuva total (mm):")
    print(faixas_c)
    print("\nCorrelação de Spearman com o CHI diário:",
          f"rajada {j.select(pl.corr('rajada_max_ms', 'chi_milhoes', method='spearman')).item():.2f} |",
          f"chuva {j.select(pl.corr('chuva_total_mm', 'chi_milhoes', method='spearman')).item():.2f}")


# ----------------------------------------------------------------------------- execução
def main():
    pasta = RAIZ / "Clima" / "INMET"
    assert pasta.exists(), f"Pasta não encontrada: {pasta}"
    print(f"Origem: {pasta}\nDestino: {DESTINO}\n")
    partes = []
    for ano in ANOS:
        z = pasta / f"{ano}.zip"
        if not z.exists():
            print(f"  {ano}.zip: não encontrado")
            continue
        p = ler_ano(z)
        if len(p) < len(ESTACOES):
            print(f"  ATENÇÃO {ano}: {len(p)} de {len(ESTACOES)} estações encontradas")
        partes += p
    h = pl.concat(partes, how="vertical_relaxed")
    antes = h.height
    h = (h.unique(subset=["estacao", "dt_utc"], keep="first", maintain_order=True)
          .filter(pl.col("dt_local").dt.year().is_between(ANOS.start, ANOS.stop - 1))
          .sort("estacao", "dt_local")
          .select("estacao", "dt_local", "dt_utc", *COLUNAS, "arquivo"))
    print(f"\nHoras lidas: {antes:,} | após remover repetidas e horas fora de 2018–2025 (hora local): {h.height:,}")

    d = diario(h)
    conferencias(h, d)
    cruzamento_chi(d)

    DESTINO.mkdir(parents=True, exist_ok=True)
    h.write_parquet(DESTINO / "inmet_horario_sp.parquet", compression="zstd")
    d.write_parquet(DESTINO / "inmet_diario_sp.parquet", compression="zstd")
    print("\nArquivos gravados:")
    for f in ("inmet_horario_sp.parquet", "inmet_diario_sp.parquet"):
        print(f"  Clima/INMET/{f} ({(DESTINO / f).stat().st_size / 1e6:.2f} MB)")
    print("Colunas horário:", h.columns)
    print("Colunas diário:", d.columns)


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/etl_04_relatorio.txt"):
        main()
