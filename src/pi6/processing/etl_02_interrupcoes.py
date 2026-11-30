# =============================================================================
# PI 6 — ETL 02: interrupções da Enel SP na cidade de São Paulo (2018–2025)
# Onde executar: Google Colab, depois da Seção 0 e dos ETLs 01 e 01b.
#
# Lê (somente leitura):
#   PI6/Energia/Aneel/Interrupções/interrupcoes-energia-eletrica-AAAA.parquet  (2018–2025)
#   PI6/Energia/Aneel/BDGD/Enel_SP_390_*.gdb.zip  (só a camada CTMT, lista de alimentadores)
#   PI6_processado/Energia/ANEEL/alimentador_distrito.parquet  (ponte 3b)
#   PI6_processado/Energia/ANEEL/conjunto_distrito.parquet     (ponte 3, plano B)
#
# Grava (PI6_processado/):
#   Energia/ANEEL/interrupcoes_enelsp_sp.parquet   uma linha por registro da ANEEL (sem ratear)
#   _controle/etl_02_relatorio.txt
#
# Regra de entrada (por versão da BDGD que vale para o ano), nesta ordem:
#   1. alimentador está na ponte 3b da versão do ano   -> "alimentador"
#   2. alimentador existe na BDGD do ano, fora da ponte -> fica de fora (fora da capital)
#   3. alimentador desconhecido na BDGD do ano, mas está
#      na ponte 3b de OUTRA versão                      -> "alimentador_outra_versao"
#   4. senão, conjunto está na ponte 3 da versão do ano -> "conjunto"
# A coluna versao_ponte diz qual versão da ponte usar no rateio.
#
# v2 (28/11/2026): causa separada em origem/tipo/grupo/detalhe (dois formatos unificados),
# marcadores derivados da taxonomia, remoção de duplicatas exatas, regra 3, diagnóstico
# do IdeMotivoInterrupcao nos dias de maior CHI. Horários como vêm da ANEEL (hora local).
# A divisão entre distritos NÃO é gravada aqui: é feita depois (DuckDB), juntando com as pontes.
# Nada é enviado ao R2.
# =============================================================================
import re
import time
import unicodedata
import zipfile

import polars as pl
import pyogrio

from pi6.config import CANDIDATAS, RAIZ, SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(20)
pl.Config.set_tbl_width_chars(220)
pl.Config.set_fmt_str_lengths(70)


ANOS = range(2018, 2026)
VIGENCIA = {2019: (2018, 2019), 2021: (2020, 2025)}      # a mesma regra dos ETLs 01 e 01b
DURACAO_MAX_MIN = 7 * 24 * 60                              # acima disso: marcado como suspeito

# Marcadores derivados da taxonomia da ANEEL (origem; tipo; grupo; detalhe), já sem acento.
# Não existe causa "chuva" nessa taxonomia (verificado no relatório da v1).
MARCADORES = {
    "causa_arvore":        pl.col("causa_detalhe").str.contains("ARVORE|VEGETA"),
    "causa_vento":         pl.col("causa_detalhe").str.contains("VENTO"),
    "causa_descarga":      pl.col("causa_detalhe").str.contains("DESCARGA"),
    "causa_animais":       pl.col("causa_detalhe").str.contains("ANIMA"),
    "causa_meio_ambiente": pl.col("causa_grupo") == "MEIO AMBIENTE",
}
COLS_ORIGINAIS = ["num_ordem", "cod_alimentador", "cod_conjunto", "nm_conjunto", "dt_inicio", "dt_fim",
                  "n_uc_afetadas", "n_consumidores_conjunto", "tipo_interrupcao", "ide_motivo", "nivel_tensao", "causa"]
T0 = time.time()


def log(msg):
    print(f"[{time.time() - T0:6.0f}s] {msg}")


def cod(col):
    """Mesmo padrão do ETL 01b: texto, sem '.0', sem espaços, maiúsculas."""
    return (pl.col(col).cast(pl.Utf8).str.strip_chars().str.replace(r"\.0$", "")
            .str.replace_all(r"\s+", "").str.to_uppercase())


def sem_acento(s):
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode() if s else s


def partes_causa(txt):
    """'INTERNA;NAO PROGRAMADA;MEIO AMBIENTE;VENTO' ou 'Interna - Nao Programada - Meio ambiente - Vento'
    -> [origem, tipo, grupo, detalhe], em maiúsculas e sem acento."""
    if not txt:
        return [None, None, None, None]
    t = sem_acento(txt).upper().strip()
    p = [x.strip() for x in (t.split(";") if ";" in t else t.split(" - "))]
    p = (p + [None] * 4)[:4]
    if p[1]:
        p[1] = p[1].replace("PROGAMADA", "PROGRAMADA")       # erro de digitação na origem (103 registros)
    return [x if x else None for x in p]


def versao_do_ano(ano):
    return next((v for v, (i, f) in VIGENCIA.items() if i <= ano <= f), None)


# ----------------------------------------------------------------------------- referências
def alimentadores_bdgd():
    """Todos os alimentadores de cada BDGD (para separar 'fora da capital' de 'desconhecido')."""
    saida = []
    for z in sorted((RAIZ / "Energia" / "Aneel").rglob("Enel_SP_390_*.zip")):
        versao = int(re.search(r"_(\d{4})-12-31", z.name).group(1))
        with zipfile.ZipFile(z) as zf:
            gdb = sorted({n.split(".gdb/")[0] + ".gdb" for n in zf.namelist() if ".gdb/" in n})[0]
        _, t = pyogrio.read_arrow(f"/vsizip/{z}/{gdb}", layer="CTMT", columns=["COD_ID"], read_geometry=False)
        saida.append(pl.from_arrow(t).select(cod("COD_ID").alias("cod_alimentador"))
                     .unique().with_columns(pl.lit(versao).alias("versao_bdgd")))
    return pl.concat(saida)


def carregar_referencias():
    p3b = pl.read_parquet(SAIDA / "Energia/ANEEL/alimentador_distrito.parquet")
    p3 = pl.read_parquet(SAIDA / "Energia/ANEEL/conjunto_distrito.parquet")
    alim_cap = p3b.select("versao_bdgd", "cod_alimentador", "cod_subestacao").unique(["versao_bdgd", "cod_alimentador"])
    conj_cap = p3.select("versao_bdgd", pl.col("cod_conjunto").cast(pl.Utf8)).unique()
    alim_bdgd = alimentadores_bdgd()
    print(f"Ponte 3b: {alim_cap.height:,} alimentadores × versão na capital | "
          f"Ponte 3: {conj_cap.height:,} conjuntos × versão | BDGD: {alim_bdgd.height:,} alimentadores × versão")
    return alim_cap, conj_cap, alim_bdgd


# ----------------------------------------------------------------------------- por ano
def processar_ano(ano, pasta, alim_cap, conj_cap, alim_bdgd):
    arq = pasta / f"interrupcoes-energia-eletrica-{ano}.parquet"
    if not arq.exists():
        print(f"  {ano}: arquivo não encontrado")
        return None, None
    versao = versao_do_ano(ano)
    df = (pl.scan_parquet(arq)
          .filter(pl.col("SigAgente").str.strip_chars() == "ELETROPAULO")
          .select(
              pl.lit(ano).alias("ano"),
              pl.lit(versao).alias("versao_bdgd"),
              pl.col("NumOrdemInterrupcao").cast(pl.Utf8).str.strip_chars().alias("num_ordem"),
              cod("DscAlimentadorSubestacao").alias("cod_alimentador"),
              pl.col("IdeConjuntoUnidadeConsumidora").cast(pl.Utf8).str.strip_chars_start("0").alias("cod_conjunto"),
              pl.col("DscConjuntoUnidadeConsumidora").str.strip_chars().alias("nm_conjunto"),
              pl.col("DatInicioInterrupcao").alias("dt_inicio"),
              pl.col("DatFimInterrupcao").alias("dt_fim"),
              pl.col("NumUnidadeConsumidora").alias("n_uc_afetadas"),
              pl.col("NumConsumidorConjunto").alias("n_consumidores_conjunto"),
              pl.col("DscTipoInterrupcao").str.strip_chars().alias("tipo_interrupcao"),
              pl.col("IdeMotivoInterrupcao").alias("ide_motivo"),
              pl.col("NumNivelTensao").alias("nivel_tensao"),
              pl.col("DscFatoGeradorInterrupcao").str.strip_chars().alias("causa"),
          )
          .collect())
    total = df.height

    # Onde o registro cai
    df = df.unique(subset=COLS_ORIGINAIS, keep="first", maintain_order=True)   # duplicatas exatas
    duplicatas = total - df.height

    # Ponte de outra versão (só para alimentadores desconhecidos na BDGD do ano)
    outra = (alim_cap.filter(pl.col("versao_bdgd") != versao)
             .sort("versao_bdgd", descending=True).unique("cod_alimentador", keep="first")
             .select("cod_alimentador", pl.col("versao_bdgd").alias("_versao_outra"),
                     pl.col("cod_subestacao").alias("_sub_outra")))
    df = (df.join(alim_cap.rename({"cod_subestacao": "cod_subestacao_bdgd"}).with_columns(pl.lit(True).alias("_alim_cap")),
                  on=["versao_bdgd", "cod_alimentador"], how="left")
            .join(alim_bdgd.with_columns(pl.lit(True).alias("_alim_bdgd")), on=["versao_bdgd", "cod_alimentador"], how="left")
            .join(conj_cap.with_columns(pl.lit(True).alias("_conj_cap")), on=["versao_bdgd", "cod_conjunto"], how="left")
            .join(outra, on="cod_alimentador", how="left")
            .with_columns(pl.col("_alim_cap", "_alim_bdgd", "_conj_cap").fill_null(False))
            .with_columns(
                pl.when(pl.col("_alim_cap")).then(pl.lit("alimentador"))
                  .when(pl.col("_alim_bdgd")).then(None)
                  .when(pl.col("_versao_outra").is_not_null()).then(pl.lit("alimentador_outra_versao"))
                  .when(pl.col("_conj_cap")).then(pl.lit("conjunto"))
                  .otherwise(None).alias("metodo_local"))
            .with_columns(
                pl.when(pl.col("metodo_local") == "alimentador_outra_versao").then(pl.col("_versao_outra"))
                  .otherwise(pl.col("versao_bdgd")).alias("versao_ponte"),
                pl.coalesce("cod_subestacao_bdgd", "_sub_outra").alias("cod_subestacao_bdgd")))
    sem = df.filter(pl.col("metodo_local").is_null() & ~pl.col("_alim_bdgd"))
    resumo = {
        "ano": ano, "registros_enel": total, "duplicatas": duplicatas,
        "alimentador": df.filter(pl.col("metodo_local") == "alimentador").height,
        "alim_outra_versao": df.filter(pl.col("metodo_local") == "alimentador_outra_versao").height,
        "conjunto": df.filter(pl.col("metodo_local") == "conjunto").height,
        "fora_capital": df.filter(pl.col("metodo_local").is_null() & pl.col("_alim_bdgd")).height,
        "sem_local": sem.height,
        "sem_local_top": ", ".join(f"{a or 'vazio'} ({n})" for a, n in
                                   sem.group_by("cod_alimentador").len().sort("len", descending=True).head(6).iter_rows()),
    }
    df = df.filter(pl.col("metodo_local").is_not_null()).drop(
        "_alim_cap", "_alim_bdgd", "_conj_cap", "_versao_outra", "_sub_outra")

    # Campos derivados
    causas = df.select("causa").unique()
    p = [partes_causa(c) for c in causas["causa"].to_list()]
    causas = causas.with_columns(*[pl.Series(nome, [x[i] for x in p], dtype=pl.Utf8) for i, nome in
                                   enumerate(("causa_origem", "causa_tipo", "causa_grupo", "causa_detalhe"))])
    df = df.join(causas, on="causa", how="left").with_columns(
        ((pl.col("dt_fim") - pl.col("dt_inicio")).dt.total_seconds() / 60).alias("duracao_min"),
        pl.col("tipo_interrupcao").str.to_lowercase().str.contains("^programada").alias("programada"),
    ).with_columns(
        pl.when(pl.col("duracao_min") >= 0)                                   # consumidor × hora interrompido
          .then(pl.col("n_uc_afetadas") * pl.col("duracao_min") / 60).alias("chi"),
        ((pl.col("duracao_min") < 0) | pl.col("duracao_min").is_null()
         | (pl.col("duracao_min") > DURACAO_MAX_MIN)).alias("duracao_suspeita"),
        *[expr.fill_null(False).alias(nome) for nome, expr in MARCADORES.items()],
    )
    return df, resumo


# ----------------------------------------------------------------------------- conferências
def conferencias(df, resumos):
    print(f"\n{'=' * 100}\nRECORTE POR ANO (registros da Enel SP)")
    r = pl.DataFrame(resumos).with_columns(
        (pl.col("alimentador") / pl.col("registros_enel")).round(3).alias("%_alim"),
        (pl.col("alim_outra_versao") / pl.col("registros_enel")).round(4).alias("%_alim_outra"),
        (pl.col("conjunto") / pl.col("registros_enel")).round(4).alias("%_conj"),
        (pl.col("fora_capital") / pl.col("registros_enel")).round(3).alias("%_fora"),
        (pl.col("sem_local") / pl.col("registros_enel")).round(4).alias("%_sem_local"))
    print(r.drop("sem_local_top"))
    print("Alimentadores mais frequentes entre os registros sem local:")
    for ano, top in r.select("ano", "sem_local_top").iter_rows():
        print(f"  {ano}: {top or '-'}")

    print(f"\n{'=' * 100}\nREPETIÇÃO DO NÚMERO DE ORDEM (o que é uma linha?)")
    por_ordem = df.group_by("ano", "num_ordem").agg(
        pl.len().alias("linhas"), pl.col("cod_conjunto").n_unique().alias("conjuntos"),
        pl.col("cod_alimentador").n_unique().alias("alimentadores"),
        pl.col("dt_inicio").n_unique().alias("inicios"))
    print(por_ordem.group_by("ano").agg(
        pl.len().alias("ordens"), (pl.col("linhas") > 1).mean().round(3).alias("%_ordens_com_+1_linha"),
        pl.col("linhas").max().alias("max_linhas"), (pl.col("conjuntos") > 1).mean().round(3).alias("%_+1_conjunto"),
        (pl.col("alimentadores") > 1).mean().round(3).alias("%_+1_alimentador"),
        (pl.col("inicios") > 1).mean().round(3).alias("%_+1_inicio")).sort("ano"))
    print(f"Duplicatas exatas removidas: {sum(x['duplicatas'] for x in resumos):,}")
    ex = por_ordem.filter(pl.col("linhas") > 1).head(1)
    if ex.height:
        print("Exemplo de ordem com mais de uma linha:")
        print(df.filter((pl.col("ano") == ex["ano"][0]) & (pl.col("num_ordem") == ex["num_ordem"][0]))
                .select("num_ordem", "cod_alimentador", "cod_conjunto", "dt_inicio", "dt_fim", "n_uc_afetadas",
                        "tipo_interrupcao", "causa").head(8))

    print(f"\n{'=' * 100}\nDURAÇÃO E CONSUMIDORES")
    print(df.group_by("ano").agg(
        pl.len().alias("registros"),
        pl.col("duracao_min").median().round(1).alias("dur_mediana_min"),
        pl.col("duracao_min").quantile(0.95).round(0).alias("dur_p95_min"),
        (pl.col("duracao_min") < 0).sum().alias("dur_negativa"),
        pl.col("duracao_min").is_null().sum().alias("dur_vazia"),
        (pl.col("duracao_min") > DURACAO_MAX_MIN).sum().alias("dur_>7dias"),
        (pl.col("n_uc_afetadas").fill_null(0) <= 0).sum().alias("uc_zero_ou_vazio"),
        pl.col("n_uc_afetadas").sum().alias("uc_afetadas"),
        (pl.col("chi").sum() / 1e6).round(2).alias("chi_milhoes"),
        pl.col("programada").mean().round(3).alias("%_programada")).sort("ano"))
    print("Período das datas:", df["dt_inicio"].min(), "a", df["dt_inicio"].max(),
          "| registros com início fora do próprio ano:",
          df.filter(pl.col("dt_inicio").dt.year() != pl.col("ano")).height)

    print(f"\n{'=' * 100}\nTIPO E MOTIVO (valores originais)")
    print(df.group_by("tipo_interrupcao").len().sort("len", descending=True))
    print(df.group_by("ano", "ide_motivo").len().sort("ano", "ide_motivo")
            .pivot(on="ide_motivo", index="ano", values="len"))
    print(df.group_by("nivel_tensao").len().sort("len", descending=True).head(10))

    print(f"\n{'=' * 100}\nCAUSAS — taxonomia unificada (grupo × detalhe)")
    print(f"Textos originais distintos: {df['causa'].n_unique()} -> combinações grupo/detalhe: "
          f"{df.select('causa_grupo', 'causa_detalhe').unique().height}")
    print(df.group_by("causa_origem", "causa_tipo", "causa_grupo", "causa_detalhe")
            .agg(pl.len().alias("registros"), (pl.col("chi").sum() / 1e6).round(2).alias("chi_milhoes"))
            .sort("registros", descending=True).head(45))
    print("\nParte do CHI por grupo de causa e ano:")
    print(df.group_by("ano", "causa_grupo").agg(pl.col("chi").sum()).with_columns(
            (pl.col("chi") / pl.col("chi").sum().over("ano")).round(3).alias("parte"))
            .pivot(on="causa_grupo", index="ano", values="parte").sort("ano"))
    print("\nParte dos registros e do CHI com cada marcador:")
    print(df.group_by("ano").agg(*[pl.col(c).mean().round(3).alias(c) for c in MARCADORES],
                                 *[(pl.col("chi").filter(pl.col(c)).sum() / pl.col("chi").sum()).round(3)
                                   .alias(f"chi_{c}") for c in ("causa_arvore", "causa_vento", "causa_descarga")])
            .sort("ano"))

    print(f"\n{'=' * 100}\nIdeMotivoInterrupcao NOS DIAS DE MAIOR CHI (para descobrir o significado dos códigos)")
    dia = df.with_columns(pl.col("dt_inicio").dt.date().alias("dia"))
    top = dia.group_by("dia").agg(pl.col("chi").sum()).sort("chi", descending=True).head(15)
    tab = (dia.join(top.select("dia"), on="dia").group_by("dia", "ide_motivo").len()
              .with_columns((pl.col("len") / pl.col("len").sum().over("dia")).round(2).alias("parte"))
              .pivot(on="ide_motivo", index="dia", values="parte")
              .join(top.with_columns((pl.col("chi") / 1e6).round(2).alias("chi_milhoes")).drop("chi"), on="dia")
              .sort("chi_milhoes", descending=True))
    print(tab)
    print("\nPara cada código: dias com mais registros e parte dos registros em dias 'normais'")
    corte = dia.group_by("dia").agg(pl.col("chi").sum())["chi"].quantile(0.9)
    dias_altos = dia.group_by("dia").agg(pl.col("chi").sum()).filter(pl.col("chi") >= corte).select("dia")
    for cod_m in sorted(df["ide_motivo"].drop_nulls().unique().to_list()):
        d = dia.filter(pl.col("ide_motivo") == cod_m)
        em_altos = d.join(dias_altos, on="dia", how="semi").height / max(d.height, 1)
        dias = d.group_by("dia").len().sort("len", descending=True).head(5)
        print(f"  código {cod_m}: {d.height:,} registros | {em_altos:.0%} nos 10% de dias de maior CHI | "
              f"dias com mais registros: " + ", ".join(f"{x} ({n})" for x, n in dias.iter_rows()))


def amostra_distritos(df):
    """Conferência de sanidade (NÃO é resultado final): rateio pelas pontes e taxa por consumidor."""
    p3b = pl.read_parquet(SAIDA / "Energia/ANEEL/alimentador_distrito.parquet")
    p3 = pl.read_parquet(SAIDA / "Energia/ANEEL/conjunto_distrito.parquet").with_columns(pl.col("cod_conjunto").cast(pl.Utf8))
    a = (df.filter(pl.col("metodo_local").str.starts_with("alimentador"))
           .join(p3b.select(pl.col("versao_bdgd").alias("versao_ponte"), "cod_alimentador", "nm_distrito",
                            pl.col("frac_do_alimentador").alias("peso")),
                 on=["versao_ponte", "cod_alimentador"]))
    c = (df.filter(pl.col("metodo_local") == "conjunto")
           .join(p3.select("versao_bdgd", "cod_conjunto", "nm_distrito", pl.col("frac_do_conjunto").alias("peso")),
                 on=["versao_bdgd", "cod_conjunto"]))
    r = pl.concat([a, c], how="diagonal_relaxed")
    cons = p3b.filter(pl.col("versao_bdgd") == p3b["versao_bdgd"].max()).group_by("nm_distrito").agg(
        pl.col("n_consumidores").sum())
    g = (r.group_by("nm_distrito").agg((pl.col("peso")).sum().alias("registros_rateados"),
                                       (pl.col("chi") * pl.col("peso")).sum().alias("chi"),
                                       (pl.col("chi") * pl.col("peso")).filter(pl.col("causa_arvore")).sum().alias("chi_arvore"))
           .join(cons, on="nm_distrito")
           .with_columns((pl.col("chi") / pl.col("n_consumidores") / len(ANOS)).round(2).alias("horas_por_consumidor_ano"),
                         (pl.col("chi_arvore") / pl.col("chi")).round(3).alias("%_chi_arvore")))
    print(f"\n{'=' * 100}\nSANIDADE — rateio por distrito 2018–2025 (conferência, NÃO é resultado final)")
    print(f"Soma dos pesos: {r['peso'].sum():,.0f} de {df.height:,} registros (o que falta é a parte fora da capital)")
    cols = ["nm_distrito", "n_consumidores", "registros_rateados", "horas_por_consumidor_ano", "%_chi_arvore"]
    print("10 distritos com MAIS horas sem energia por consumidor/ano:")
    print(g.sort("horas_por_consumidor_ano", descending=True).select(cols).head(10))
    print("10 distritos com MENOS horas sem energia por consumidor/ano:")
    print(g.sort("horas_por_consumidor_ano").select(cols).head(10))


# ----------------------------------------------------------------------------- execução
def main():
    assert RAIZ.exists(), f"Pasta não encontrada. Tentei: {[str(p) for p in CANDIDATAS]}"
    for f in ("alimentador_distrito.parquet", "conjunto_distrito.parquet"):
        assert (SAIDA / "Energia/ANEEL" / f).exists(), f"{f} não encontrado — rode os ETLs 01 e 01b antes"
    pasta = next(p for p in (RAIZ / "Energia" / "Aneel").iterdir()
                 if p.is_dir() and p.name.lower().startswith("interrup"))
    print(f"Origem: {pasta}\nDestino: {SAIDA}\n")

    alim_cap, conj_cap, alim_bdgd = carregar_referencias()
    partes, resumos = [], []
    for ano in ANOS:
        df, resumo = processar_ano(ano, pasta, alim_cap, conj_cap, alim_bdgd)
        if df is None:
            continue
        log(f"{ano}: {resumo['registros_enel']:,} registros Enel SP -> {df.height:,} na capital")
        partes.append(df)
        resumos.append(resumo)
    df = pl.concat(partes, how="vertical_relaxed").sort("dt_inicio")

    conferencias(df, resumos)
    amostra_distritos(df)

    destino = SAIDA / "Energia/ANEEL/interrupcoes_enelsp_sp.parquet"
    df.write_parquet(destino, compression="zstd")
    print(f"\nArquivo gravado: {destino} ({destino.stat().st_size / 1e6:.1f} MB, {df.height:,} linhas, "
          f"{len(df.columns)} colunas)")
    print("Colunas:", df.columns)
    log("fim")


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/etl_02_relatorio.txt"):
        main()
