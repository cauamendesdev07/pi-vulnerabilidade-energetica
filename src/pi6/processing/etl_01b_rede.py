# =============================================================================
# PI 6 — ETL 01b: rede elétrica (alimentadores × distritos e indicadores de rede)
# Onde executar: Google Colab, depois da Seção 0 (pip install + montar o Drive)
#                e depois do ETL 01 (usa o distritos.parquet que ele gerou).
#
# Lê (somente leitura):
#   PI6/Energia/Aneel/BDGD/Enel_SP_390_*.gdb.zip
#       CTMT  (alimentadores)        UNTRD/UNTRMT (transformadores, pontos)
#       UCBT_tab (consumidores BT)   SSDMT (trechos de média tensão, linhas)
#   PI6_processado/Infraestrutura-Cidade/GEOSAMPA/distritos.parquet  (ETL 01)
#   PI6/Energia/Aneel/Interrupções/*.parquet  (só para conferir a cobertura)
#
# Grava (PI6_processado/):
#   Energia/ANEEL/alimentador_distrito.parquet   ponte alimentador × distrito (peso = consumidores)
#   Energia/ANEEL/rede_distrito.parquet          indicadores de rede por distrito e versão da BDGD
#   _controle/etl_01b_mapa.png  e  _controle/etl_01b_relatorio.txt
#
# Método: cada consumidor (UCBT) é localizado pelo transformador que o atende
# (ponto). O peso de um alimentador num distrito é a parte dos seus consumidores
# que fica dentro do distrito. Nada é enviado ao R2.
# =============================================================================
import re
import time
import zipfile

import geopandas as gpd
import matplotlib
import matplotlib.pyplot as plt
import pandas as pd
import polars as pl
import pyogrio

from pi6.config import CANDIDATAS, RAIZ, SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

matplotlib.use("Agg")
pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)


CRS_METRICO = 31983
VIGENCIA = {2019: (2018, 2019), 2021: (2020, 2025)}      # a mesma regra do ETL 01
MUN_CAPITAL = "3550308"
SO_ATIVOS = True          # conta só consumidores ativos (SIT_ATIV = "AT")
T0 = time.time()


def log(msg):
    print(f"[{time.time() - T0:6.0f}s] {msg}")


# ----------------------------------------------------------------------------- utilidades
def caminho_gdb(zip_path):
    with zipfile.ZipFile(zip_path) as z:
        gdbs = sorted({n.split(".gdb/")[0] + ".gdb" for n in z.namelist() if ".gdb/" in n})
    return f"/vsizip/{zip_path}/{gdbs[0]}"


def camada(gdb, *nomes):
    """Primeira camada existente entre os nomes (ignora maiúsculas e o sufixo _tab)."""
    existentes = {re.sub(r"_TAB$", "", n.upper()): n for n, _ in pyogrio.list_layers(gdb)}
    for n in nomes:
        if n in existentes:
            return existentes[n]
    raise SystemExit(f"Nenhuma das camadas {nomes} encontrada em {gdb}")


def campos(gdb, lay):
    return list(pyogrio.read_info(gdb, layer=lay)["fields"])


def ler_tabela(gdb, lay, colunas):
    """Lê só as colunas pedidas, sem geometria, direto para Polars (rápido e leve)."""
    _, tabela = pyogrio.read_arrow(gdb, layer=lay, columns=colunas, read_geometry=False)
    return pl.from_arrow(tabela)


def cod(col):
    """Código padronizado: texto, sem '.0', sem espaços, maiúsculas ('ABR  0101' -> 'ABR0101')."""
    return (pl.col(col).cast(pl.Utf8).str.strip_chars().str.replace(r"\.0$", "")
            .str.replace_all(r"\s+", "").str.to_uppercase())


def vazio_para_nulo(col):
    return pl.when(pl.col(col).is_in(["", "0"])).then(None).otherwise(pl.col(col)).alias(col)


# ----------------------------------------------------------------------------- 1. ponte
def ponte_alimentador(gdb, versao, distritos):
    # Alimentadores
    lay = camada(gdb, "CTMT")
    f = campos(gdb, lay)
    col_nome = next((c for c in ("NOM", "NOME") if c in f), None)
    ctmt = (ler_tabela(gdb, lay, ["COD_ID", "SUB"] + ([col_nome] if col_nome else []))
            .with_columns(cod("COD_ID").alias("cod_alimentador"), cod("SUB").alias("cod_subestacao"))
            .unique("cod_alimentador"))
    log(f"CTMT: {ctmt.height:,} alimentadores")

    # Transformadores (pontos) -> distrito
    lay_tr = camada(gdb, "UNTRMT", "UNTRD")
    tr = pyogrio.read_dataframe(gdb, layer=lay_tr, columns=["COD_ID", "CTMT", "MUN"], use_arrow=True)
    tr = tr.to_crs(CRS_METRICO)
    tr = gpd.sjoin(tr, distritos[["cd_distrito", "nm_distrito", "geometry"]], how="left", predicate="within")
    tr = tr[~tr.index.duplicated(keep="first")]
    trp = (pl.from_pandas(pd.DataFrame(tr.drop(columns=["geometry", "index_right"], errors="ignore")))
           .with_columns(cod("COD_ID").alias("cod_tr"), cod("CTMT").alias("ctmt_tr"))
           .with_columns(vazio_para_nulo("ctmt_tr"))
           .unique("cod_tr")
           .select("cod_tr", "ctmt_tr", "cd_distrito", "nm_distrito"))
    sem_ctmt = trp["ctmt_tr"].null_count() / max(trp.height, 1)
    log(f"{lay_tr}: {trp.height:,} transformadores | {trp['cd_distrito'].is_not_null().mean():.1%} na capital "
        f"| {sem_ctmt:.1%} sem alimentador preenchido")

    # Consumidores BT -> transformador -> distrito
    lay_uc = camada(gdb, "UCBT")
    fu = campos(gdb, lay_uc)
    col_tr = next(c for c in ("UNI_TR_MT", "UNI_TR_D") if c in fu)
    cols = [col_tr, "CTMT", "MUN"] + (["SIT_ATIV"] if "SIT_ATIV" in fu else [])
    log(f"Lendo {lay_uc} ({col_tr}, CTMT, MUN) — pode levar alguns minutos")
    uc = ler_tabela(gdb, lay_uc, cols)
    total_lido = uc.height
    if SO_ATIVOS and "SIT_ATIV" in uc.columns:
        uc = uc.filter(pl.col("SIT_ATIV").cast(pl.Utf8).str.strip_chars() == "AT")
    uc = (uc.with_columns(cod(col_tr).alias("cod_tr"), cod("CTMT").alias("ctmt_uc"),
                          pl.col("MUN").cast(pl.Utf8).str.strip_chars().alias("mun"))
            .with_columns(vazio_para_nulo("ctmt_uc"))
            .group_by("cod_tr", "ctmt_uc", "mun").agg(pl.len().alias("n")))
    log(f"{lay_uc}: {total_lido:,} lidos | {uc['n'].sum():,} " + ("ativos" if SO_ATIVOS else "considerados"))

    uc = uc.join(trp, on="cod_tr", how="left").with_columns(
        pl.coalesce("ctmt_uc", "ctmt_tr").alias("cod_alimentador"))
    achou_tr = uc.join(trp.select("cod_tr"), on="cod_tr", how="semi")["n"].sum() / uc["n"].sum()
    sem_alim = uc.filter(pl.col("cod_alimentador").is_null())["n"].sum() / uc["n"].sum()
    print(f"  Consumidores com transformador localizado: {achou_tr:.1%} | sem alimentador: {sem_alim:.1%}")

    # Conferência do recorte da capital: posição do transformador × município declarado
    loc = uc.join(trp.select("cod_tr"), on="cod_tr", how="semi")
    dentro = loc.filter(pl.col("cd_distrito").is_not_null())
    cap_decl = loc.filter(pl.col("mun") == MUN_CAPITAL)
    if dentro.height and cap_decl.height:
        a = dentro.filter(pl.col("mun") == MUN_CAPITAL)["n"].sum() / dentro["n"].sum()
        b = cap_decl.filter(pl.col("cd_distrito").is_not_null())["n"].sum() / cap_decl["n"].sum()
        print(f"  Conferência: {a:.1%} dos consumidores dentro dos distritos declaram MUN=capital | "
              f"{b:.1%} dos que declaram MUN=capital caem dentro dos distritos")

    # Agregação alimentador × distrito
    base = loc.filter(pl.col("cod_alimentador").is_not_null())
    tot_alim = base.group_by("cod_alimentador").agg(pl.col("n").sum().alias("n_consumidores_alimentador"))
    ponte = (base.filter(pl.col("cd_distrito").is_not_null())
             .group_by("cod_alimentador", "cd_distrito", "nm_distrito").agg(pl.col("n").sum().alias("n_consumidores"))
             .join(tot_alim, on="cod_alimentador")
             .with_columns((pl.col("n_consumidores") / pl.col("n_consumidores_alimentador")).alias("frac_do_alimentador"))
             .with_columns((pl.col("n_consumidores") / pl.col("n_consumidores").sum().over("cd_distrito")).alias("frac_do_distrito"))
             .with_columns(pl.col("frac_do_alimentador").sum().over("cod_alimentador").alias("frac_alimentador_na_capital"))
             .join(ctmt.select("cod_alimentador", "cod_subestacao"), on="cod_alimentador", how="left")
             .with_columns(pl.lit(versao).alias("versao_bdgd"),
                           pl.lit(VIGENCIA.get(versao, (None, None))[0]).alias("ano_inicio"),
                           pl.lit(VIGENCIA.get(versao, (None, None))[1]).alias("ano_fim")))
    fora_ctmt = ponte.join(ctmt.select("cod_alimentador"), on="cod_alimentador", how="anti")["cod_alimentador"].n_unique()
    print(f"  Ponte: {ponte.height:,} pares | {ponte['cod_alimentador'].n_unique():,} alimentadores na capital "
          f"| {ponte['cd_distrito'].n_unique()} distritos | {ponte['n_consumidores'].sum():,} consumidores"
          + (f" | ATENÇÃO: {fora_ctmt} alimentadores não estão na CTMT" if fora_ctmt else ""))
    n_tr_distrito = trp.filter(pl.col("cd_distrito").is_not_null()).group_by("cd_distrito").agg(
        pl.len().alias("n_transformadores"))
    return ponte, ctmt, n_tr_distrito


# ----------------------------------------------------------------------------- 2. rede MT
def rede_mt(gdb, distritos):
    lay = camada(gdb, "SSDMT")
    f = campos(gdb, lay)
    # Só TIP_INST (BDGD 2021+) separa aérea × subterrânea de forma confiável. Na BDGD 2019,
    # ODI_FAS = 120001 NÃO indica rede subterrânea (execução de 28/11/2026: o centro saía aéreo).
    col_tipo = "TIP_INST" if "TIP_INST" in f else None
    cols = ["CTMT", "DESCR"] + ([col_tipo] if col_tipo else [])
    log(f"Lendo {lay} com geometria (coluna de tipo: {col_tipo}) — pode levar alguns minutos")
    s = pyogrio.read_dataframe(gdb, layer=lay, columns=cols, use_arrow=True)
    n0 = len(s)
    ficticio = s["DESCR"].fillna("").str.contains("fict", case=False)
    s = s[~ficticio].to_crs(CRS_METRICO)
    s["comp_m"] = s.geometry.length
    s["subterranea"] = s[col_tipo].fillna("").str.upper().str.contains("SUBT") if col_tipo else False
    print(f"  {lay}: {n0:,} trechos | {ficticio.sum():,} fictícios (diagrama, descartados)")
    if col_tipo:
        print(f"  {s.loc[s['subterranea'], 'comp_m'].sum() / s['comp_m'].sum():.1%} do comprimento é subterrâneo | "
              f"valores de {col_tipo}: " + ", ".join(f"{k} ({v:,})" for k, v in s[col_tipo].value_counts().head(6).items()))
    else:
        print("  sem TIP_INST: km aéreo/subterrâneo ficam vazios nesta versão (só o total de km é calculado)")

    # Cada trecho vai para o distrito do seu ponto representativo (trechos são curtos)
    pts = gpd.GeoDataFrame(s[["comp_m", "subterranea"]], geometry=s.geometry.representative_point(), crs=CRS_METRICO)
    pts = gpd.sjoin(pts, distritos[["cd_distrito", "geometry"]], how="inner", predicate="within")
    pts = pts[~pts.index.duplicated(keep="first")]
    pts["comp_sub"] = pts["comp_m"].where(pts["subterranea"], 0.0)
    g = pts.groupby("cd_distrito", as_index=False).agg(km_mt_total=("comp_m", "sum"),
                                                       km_mt_subterranea=("comp_sub", "sum"))
    g[["km_mt_total", "km_mt_subterranea"]] /= 1000
    g["km_mt_aerea"] = g["km_mt_total"] - g["km_mt_subterranea"]
    g["pct_rede_aerea"] = g["km_mt_aerea"] / g["km_mt_total"]
    if not col_tipo:
        g[["km_mt_subterranea", "km_mt_aerea", "pct_rede_aerea"]] = float("nan")
    print(f"  Rede MT na capital: {g['km_mt_total'].sum():,.0f} km"
          + (f" ({g['km_mt_aerea'].sum() / g['km_mt_total'].sum():.1%} aérea)" if col_tipo else ""))
    return g


def rede_distrito(ponte, n_tr, mt, distritos, versao):
    p = ponte.group_by("cd_distrito").agg(pl.col("n_consumidores").sum(),
                                          pl.col("cod_alimentador").n_unique().alias("n_alimentadores"))
    d = pd.DataFrame(distritos[["cd_distrito", "nm_distrito", "area_km2"]])
    d = (d.merge(p.to_pandas(), on="cd_distrito", how="left")
          .merge(n_tr.to_pandas(), on="cd_distrito", how="left")
          .merge(mt, on="cd_distrito", how="left"))
    d["km_mt_por_km2"] = d["km_mt_total"] / d["area_km2"]
    d["versao_bdgd"] = versao
    d["ano_inicio"], d["ano_fim"] = VIGENCIA.get(versao, (None, None))
    return d


# ----------------------------------------------------------------------------- 3. conferências
def cobertura_interrupcoes(ponte, ctmt, versao):
    pasta = next((p for p in (RAIZ / "Energia" / "Aneel").iterdir()
                  if p.is_dir() and p.name.lower().startswith("interrup")), None)
    ini, fim = VIGENCIA.get(versao, (None, None))
    if pasta is None or ini is None:
        return
    print(f"\n  Cobertura das interrupções da Enel SP (BDGD {versao}):")
    alim_ponte = ponte.select("cod_alimentador").unique()
    for ano in range(ini, fim + 1):
        arq = pasta / f"interrupcoes-energia-eletrica-{ano}.parquet"
        if not arq.exists():
            continue
        it = (pl.scan_parquet(arq)
              .filter(pl.col("SigAgente").str.strip_chars() == "ELETROPAULO")
              .with_columns(cod("DscAlimentadorSubestacao").alias("cod_alimentador"))
              .group_by("cod_alimentador").agg(pl.len().alias("n")).collect())
        tot = it["n"].sum()
        em_ctmt = it.join(ctmt.select("cod_alimentador"), on="cod_alimentador", how="semi")["n"].sum()
        na_cap = it.join(alim_ponte, on="cod_alimentador", how="semi")["n"].sum()
        print(f"    {ano}: {tot:>8,} registros | alimentador na BDGD: {em_ctmt / tot:6.1%} | "
              f"alimentador com consumidores na capital: {na_cap / tot:6.1%}")


def mapa(rede, destino):
    distritos = gpd.read_parquet(SAIDA / "Infraestrutura-Cidade/GEOSAMPA/distritos.parquet")
    v = rede["versao_bdgd"].max()
    g = distritos[["cd_distrito", "geometry"]].merge(rede[rede["versao_bdgd"] == v], on="cd_distrito")
    fig, ax = plt.subplots(1, 2, figsize=(14, 9))
    for a, col, tit in ((ax[0], "pct_rede_aerea", "% da rede de média tensão que é aérea"),
                        (ax[1], "n_consumidores", "Consumidores BT ativos")):
        g.plot(column=col, ax=a, legend=True, cmap="viridis", edgecolor="white", linewidth=0.3,
               missing_kwds={"color": "lightgrey"})
        a.set_title(f"{tit} — BDGD {v}")
        a.set_axis_off()
    fig.tight_layout()
    fig.savefig(destino, dpi=120)
    plt.close(fig)


# ----------------------------------------------------------------------------- execução
def main():
    assert RAIZ.exists(), f"Pasta não encontrada. Tentei: {[str(p) for p in CANDIDATAS]}"
    arq_d = SAIDA / "Infraestrutura-Cidade/GEOSAMPA/distritos.parquet"
    assert arq_d.exists(), "distritos.parquet não encontrado — rode o ETL 01 antes"
    (SAIDA / "Energia/ANEEL").mkdir(parents=True, exist_ok=True)
    (SAIDA / "_controle").mkdir(parents=True, exist_ok=True)
    print(f"Origem: {RAIZ}\nDestino: {SAIDA}\n")

    distritos = gpd.read_parquet(arq_d).to_crs(CRS_METRICO)
    print(f"Distritos: {len(distritos)}")

    pontes, redes = [], []
    for z in sorted((RAIZ / "Energia" / "Aneel").rglob("Enel_SP_390_*.zip")):
        versao = int(re.search(r"_(\d{4})-12-31", z.name).group(1))
        print(f"\n{'=' * 90}\nBDGD {versao} — {z.name}")
        if versao not in VIGENCIA:
            print(f"  ATENÇÃO: BDGD {versao} sem vigência definida em VIGENCIA — defina antes de usar")
        gdb = caminho_gdb(z)
        ponte, ctmt, n_tr = ponte_alimentador(gdb, versao, distritos)
        mt = rede_mt(gdb, distritos)
        cobertura_interrupcoes(ponte, ctmt, versao)
        pontes.append(ponte)
        redes.append(rede_distrito(ponte, n_tr, mt, distritos, versao))

    ponte = pl.concat(pontes, how="diagonal_relaxed").select(
        "versao_bdgd", "ano_inicio", "ano_fim", "cod_alimentador", "cod_subestacao", "cd_distrito", "nm_distrito",
        "n_consumidores", "n_consumidores_alimentador", "frac_do_alimentador", "frac_do_distrito",
        "frac_alimentador_na_capital").sort("versao_bdgd", "cod_alimentador", "cd_distrito")
    rede = pd.concat(redes, ignore_index=True)

    # % de rede aérea: característica estrutural. Versões sem medida válida recebem o valor
    # da versão mais recente que tem a medida; a coluna pct_rede_aerea_versao diz de onde veio.
    rede["pct_rede_aerea_versao"] = rede["versao_bdgd"].where(rede["pct_rede_aerea"].notna())
    com_medida = rede[rede["pct_rede_aerea"].notna()]
    if not com_medida.empty:
        ref = com_medida[com_medida["versao_bdgd"] == com_medida["versao_bdgd"].max()]
        ref = ref.set_index("cd_distrito")
        sem_medida = rede.groupby("versao_bdgd")["pct_rede_aerea"].transform(lambda x: x.isna().all())
        faltam = sem_medida.astype(bool)
        rede.loc[faltam, "pct_rede_aerea"] = rede.loc[faltam, "cd_distrito"].map(ref["pct_rede_aerea"])
        rede.loc[faltam, "pct_rede_aerea_versao"] = rede.loc[faltam, "cd_distrito"].map(ref["versao_bdgd"])
        for v in sorted(rede.loc[faltam, "versao_bdgd"].unique()):
            print(f"  BDGD {v}: pct_rede_aerea copiado da BDGD {int(ref['versao_bdgd'].iloc[0])} "
                  f"(km aéreo/subterrâneo continuam vazios)")

    # Conferências finais
    print(f"\n{'=' * 90}\nCONFERÊNCIAS")
    soma_d = ponte.group_by("versao_bdgd", "cd_distrito").agg(pl.col("frac_do_distrito").sum())
    print(f"  frac_do_distrito soma 1 em todos os distritos: {bool(((soma_d['frac_do_distrito'] - 1).abs() < 1e-9).all())}")
    print(f"  frac_alimentador_na_capital ≤ 1: {bool((ponte['frac_alimentador_na_capital'] <= 1 + 1e-9).all())}")
    for v in sorted(rede["versao_bdgd"].unique()):
        r = rede[rede["versao_bdgd"] == v]
        sem = r[r["n_consumidores"].isna()]["nm_distrito"].tolist()
        print(f"  BDGD {v}: distritos sem consumidores localizados: {sem or 'nenhum'} | "
              f"% aéreo vindo da BDGD {sorted(r['pct_rede_aerea_versao'].dropna().astype(int).unique().tolist())}")
        print("   5 distritos com MAIS rede aérea (%):",
              r.nlargest(5, "pct_rede_aerea")[["nm_distrito", "pct_rede_aerea"]].round(3).values.tolist())
        print("   5 distritos com MENOS rede aérea (%):",
              r.nsmallest(5, "pct_rede_aerea")[["nm_distrito", "pct_rede_aerea"]].round(3).values.tolist())
    print("\nAmostra da ponte (alimentadores divididos entre distritos):")
    multi = ponte.filter(pl.col("cod_alimentador").count().over("versao_bdgd", "cod_alimentador") > 1)
    print(multi.head(10).to_pandas().round(3).to_string(index=False))

    ponte.write_parquet(SAIDA / "Energia/ANEEL/alimentador_distrito.parquet")
    rede.to_parquet(SAIDA / "Energia/ANEEL/rede_distrito.parquet", index=False)
    mapa(rede, SAIDA / "_controle/etl_01b_mapa.png")
    print("\nArquivos gravados:")
    for f in ("Energia/ANEEL/alimentador_distrito.parquet", "Energia/ANEEL/rede_distrito.parquet",
              "_controle/etl_01b_mapa.png"):
        print(f"  {f} ({(SAIDA / f).stat().st_size / 1e6:.2f} MB)")
    log("fim")


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/etl_01b_relatorio.txt"):
        main()
