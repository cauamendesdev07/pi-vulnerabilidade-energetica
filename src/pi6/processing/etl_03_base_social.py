# =============================================================================
# PI 6 — ETL 03: base social e territorial por distrito
# Onde executar: Google Colab, depois da Seção 0 e do ETL 01 (usa distritos.parquet).
#
# Lê (somente leitura, GeoSampa no Drive):
#   indice_paulista_vulnerabilidadesocial.geojson  (setores censitários, Censo 2022)
#   habita2geosampa_habi_favela2geosampa.geojson   (favelas)
#   subprefeitura.geojson                          (32 subprefeituras)
#   PI6_processado/Infraestrutura-Cidade/GEOSAMPA/distritos.parquet
#
# Grava (PI6_processado/Infraestrutura-Cidade/GEOSAMPA/):
#   distrito_social.parquet      uma linha por distrito: população, domicílios, densidade,
#                                população por código IPVS, domicílios em favela, subprefeitura
#   setores_censitarios.parquet  um setor por linha (sem geometria): população, domicílios,
#                                código IPVS, distrito e ponto central (para pesos por população)
#   subprefeituras.parquet       dimensão com geometria (mapa por subprefeitura)
#   ../../_controle/etl_03_mapa.png  e  etl_03_relatorio.txt
# Nada é enviado ao R2.
# =============================================================================

import geopandas as gpd
import matplotlib
import matplotlib.pyplot as plt
import pandas as pd

from pi6.config import RAIZ, SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

matplotlib.use("Agg")
pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 25)

GS = RAIZ / "Infraestrutura e Cidade" / "GeoSampa"
DESTINO = SAIDA / "Infraestrutura-Cidade" / "GEOSAMPA"
CRS_METRICO = 31983
# Legenda do IPVS (SEADE): 1 baixíssima, 2 muito baixa, 3 baixa, 4 média, 5 alta (urbana),
# 6 muito alta (aglomerados subnormais), 7 alta (rural). Execução de 28/11/2026: códigos 1–6 e vazio
# (0,6% da população); legenda confirmada por fonte secundária que usa o IPVS do GeoSampa.
IPVS_ALTA = {"5", "6", "7"}


def ler(nome):
    arq = GS / nome
    assert arq.exists(), f"Arquivo não encontrado: {arq}"
    g = gpd.read_file(arq)
    g = g.set_crs(CRS_METRICO) if g.crs is None else g.to_crs(CRS_METRICO)
    g["geometry"] = g.geometry.make_valid()
    print(f"{nome}: {len(g):,} feições")
    return g


def num(s):
    return pd.to_numeric(s, errors="coerce")


# ----------------------------------------------------------------------------- 1. setores (IPVS)
def setores(distritos):
    s = ler("indice_paulista_vulnerabilidadesocial.geojson")
    s["populacao"] = num(s["qt_populacao"])
    s["domicilios"] = num(s["qt_domicilio"])
    s["ipvs"] = s["cd_indice_vulnerabilidade_social"].astype(str).str.strip().str.replace(r"\.0$", "", regex=True)
    s.loc[s["ipvs"].isin(["", "None", "nan", "NaN"]), "ipvs"] = pd.NA
    s["cd_setor"] = s["cd_original_setor_censitario"].astype(str).str.strip()

    print(f"  População: {s['populacao'].sum():,.0f} | domicílios: {s['domicilios'].sum():,.0f} | "
          f"setores sem população: {s['populacao'].isna().sum():,}")
    print(f"  Ano do censo: {s['an_censo_demografico'].unique().tolist()} | "
          f"ano do IPVS: {s['an_vulnerabilidade_social'].unique().tolist()}")
    print("  Código IPVS (cd_indice_vulnerabilidade_social) — setores e população:")
    print(s.groupby("ipvs", dropna=False).agg(setores=("cd_setor", "size"), populacao=("populacao", "sum"))
            .assign(pct_pop=lambda x: (x["populacao"] / x["populacao"].sum()).round(3)).to_string())

    # Setor -> distrito pelo ponto interno do setor (setores são bem menores que distritos)
    pts = s[["cd_setor", "geometry"]].copy()
    pts["geometry"] = s.geometry.representative_point()
    pts = gpd.sjoin(pts, distritos[["cd_distrito", "nm_distrito", "geometry"]], how="left", predicate="within")
    pts = pts[~pts.index.duplicated(keep="first")]
    s["cd_distrito"], s["nm_distrito"] = pts["cd_distrito"], pts["nm_distrito"]
    centro = pts.geometry.to_crs(4326)
    s["lon"], s["lat"] = centro.x.round(6), centro.y.round(6)
    fora = s["cd_distrito"].isna()
    print(f"  Setores sem distrito: {fora.sum():,} ({s.loc[fora, 'populacao'].sum():,.0f} habitantes)")
    return s


# ----------------------------------------------------------------------------- 2. favelas
def favelas(distritos):
    f = ler("habita2geosampa_habi_favela2geosampa.geojson")
    f["dom_favela"] = num(f["tot_domicilio"]).fillna(0)
    f["area_total"] = f.geometry.area
    print(f"  Domicílios em favelas: {f['dom_favela'].sum():,.0f} | sem nº de domicílios: "
          f"{(num(f['tot_domicilio']).isna() | (num(f['tot_domicilio']) == 0)).sum():,}")
    # Favelas podem cruzar a divisa entre distritos: rateio dos domicílios pela área
    x = gpd.overlay(f[["dom_favela", "area_total", "geometry"]].reset_index(names="id_favela"),
                    distritos[["cd_distrito", "geometry"]], how="intersection", keep_geom_type=True)
    x["frac"] = (x.geometry.area / x["area_total"]).clip(0, 1)
    x["dom"] = x["dom_favela"] * x["frac"]
    x["area_km2"] = x.geometry.area / 1e6
    cruzam = x.groupby("id_favela")["cd_distrito"].nunique().gt(1).sum()
    print(f"  Favelas que cruzam divisa de distrito: {cruzam} | domicílios rateados: {x['dom'].sum():,.0f}")
    pt = f[["geometry"]].copy()
    pt["geometry"] = f.geometry.representative_point()
    n = gpd.sjoin(pt, distritos[["cd_distrito", "geometry"]], predicate="within").groupby("cd_distrito").size()
    return (x.groupby("cd_distrito").agg(domicilios_favela=("dom", "sum"), area_favela_km2=("area_km2", "sum"))
             .join(n.rename("n_favelas")).reset_index())


# ----------------------------------------------------------------------------- 3. subprefeituras
def subprefeituras(distritos):
    sp = ler("subprefeitura.geojson")
    sp = sp.rename(columns={"cd_identificador_subprefeitura": "id_subprefeitura"})
    sp["id_subprefeitura"] = sp["id_subprefeitura"].astype(str).str.strip()
    dim = sp[["id_subprefeitura", "cd_subprefeitura", "nm_subprefeitura", "sg_subprefeitura",
              "cd_regiao_05", "nm_regiao_05", "cd_regiao_08", "nm_regiao_08", "geometry"]].copy()
    dim["nm_subprefeitura"] = dim["nm_subprefeitura"].str.strip().str.upper()

    # 1º: pelo código (no ETL 01, distritos.cd_subprefeitura = cd_identificador_subprefeitura)
    d = pd.DataFrame(distritos[["cd_distrito"]])
    d["id_subprefeitura"] = distritos["cd_subprefeitura"].astype(str).str.strip().str.replace(r"\.0$", "", regex=True)
    d = d.merge(dim[["id_subprefeitura", "nm_subprefeitura", "sg_subprefeitura"]], on="id_subprefeitura", how="left")
    # 2º: onde o código não bateu, pela localização (ponto interno do distrito)
    falta = d["nm_subprefeitura"].isna()
    if falta.any():
        pt = distritos.loc[falta.values, ["cd_distrito", "geometry"]].copy()
        pt["geometry"] = pt.geometry.representative_point()
        j = gpd.sjoin(pt, dim, predicate="within")[["cd_distrito", "id_subprefeitura", "nm_subprefeitura", "sg_subprefeitura"]]
        d = d[~falta].merge(j, how="outer") if not d[~falta].empty else j
    print(f"  Distritos com subprefeitura pelo código: {(~falta).sum()} | pela localização: {falta.sum()} | "
          f"sem subprefeitura: {d['nm_subprefeitura'].isna().sum()} | subprefeituras usadas: {d['nm_subprefeitura'].nunique()}")
    return dim, d


# ----------------------------------------------------------------------------- execução
def main():
    arq_d = DESTINO / "distritos.parquet"
    assert arq_d.exists(), "distritos.parquet não encontrado — rode o ETL 01 antes"
    distritos = gpd.read_parquet(arq_d).to_crs(CRS_METRICO)
    print(f"Origem: {GS}\nDestino: {DESTINO}\nDistritos: {len(distritos)}\n")

    print("=" * 90 + "\n1. SETORES CENSITÁRIOS (IPVS, Censo 2022)")
    s = setores(distritos)
    print("\n" + "=" * 90 + "\n2. FAVELAS")
    fav = favelas(distritos)
    print("\n" + "=" * 90 + "\n3. SUBPREFEITURAS")
    dim_sp, d_sp = subprefeituras(distritos)

    # Agregação por distrito
    ag = s.dropna(subset=["cd_distrito"]).groupby("cd_distrito").agg(
        populacao=("populacao", "sum"), domicilios=("domicilios", "sum"), n_setores=("cd_setor", "size"))
    pop_ipvs = (s.dropna(subset=["cd_distrito", "ipvs"]).pivot_table(index="cd_distrito", columns="ipvs",
                values="populacao", aggfunc="sum", fill_value=0).add_prefix("pop_ipvs_"))
    alta = [c for c in pop_ipvs.columns if c.replace("pop_ipvs_", "") in IPVS_ALTA]
    base = pd.DataFrame(distritos[["cd_distrito", "nm_distrito", "area_km2"]])
    out = (base.merge(ag, on="cd_distrito", how="left").merge(pop_ipvs, on="cd_distrito", how="left")
               .merge(fav, on="cd_distrito", how="left")
               .merge(d_sp[["cd_distrito", "nm_subprefeitura", "sg_subprefeitura"]], on="cd_distrito", how="left"))
    for c in ["domicilios_favela", "area_favela_km2", "n_favelas"] + list(pop_ipvs.columns):
        out[c] = out[c].fillna(0)
    out["densidade_hab_km2"] = (out["populacao"] / out["area_km2"]).round(1)
    out["pct_pop_ipvs_alta"] = (out[alta].sum(axis=1) / out["populacao"]).round(4) if alta else pd.NA
    out["pct_domicilios_favela"] = (out["domicilios_favela"] / out["domicilios"]).round(4)
    out["ano_censo"] = 2022
    out["fonte"] = "GeoSampa: IPVS (setores Censo 2022), HABISP favelas, subprefeituras"

    print("\n" + "=" * 90 + "\nCONFERÊNCIAS")
    print(f"  População nos distritos: {out['populacao'].sum():,.0f} de {s['populacao'].sum():,.0f} "
          f"| domicílios: {out['domicilios'].sum():,.0f}")
    print(f"  Distritos sem população: {out['populacao'].isna().sum()} | "
          f"pct_domicilios_favela > 1: {(out['pct_domicilios_favela'] > 1).sum()} (fontes e anos diferentes)")
    print(f"  Grupos IPVS somados como 'alta': {alta or 'nenhum — conferir códigos'} ")
    cols = ["nm_distrito", "nm_subprefeitura", "populacao", "densidade_hab_km2", "pct_pop_ipvs_alta", "pct_domicilios_favela"]
    for titulo, col in (("MAIS populosos", "populacao"), ("MAIS densos", "densidade_hab_km2"),
                        ("MAIOR % de domicílios em favela", "pct_domicilios_favela"),
                        ("MAIOR % da população em IPVS alto", "pct_pop_ipvs_alta")):
        if out[col].notna().any():
            print(f"\n  5 distritos com {titulo}:")
            print(out.nlargest(5, col)[cols].to_string(index=False))

    DESTINO.mkdir(parents=True, exist_ok=True)
    (SAIDA / "_controle").mkdir(parents=True, exist_ok=True)
    out.to_parquet(DESTINO / "distrito_social.parquet", index=False)
    pd.DataFrame(s[["cd_setor", "populacao", "domicilios", "ipvs", "cd_distrito", "nm_distrito", "lon", "lat",
                    "an_censo_demografico"]]).to_parquet(DESTINO / "setores_censitarios.parquet", index=False)
    dim_sp.to_parquet(DESTINO / "subprefeituras.parquet", index=False)

    g = distritos[["cd_distrito", "geometry"]].merge(out, on="cd_distrito")
    fig, ax = plt.subplots(1, 3, figsize=(20, 9))
    for a, col, tit in ((ax[0], "densidade_hab_km2", "Habitantes por km² (Censo 2022)"),
                        (ax[1], "pct_pop_ipvs_alta", "% da população em IPVS alto "),
                        (ax[2], "pct_domicilios_favela", "% de domicílios em favela")):
        if g[col].notna().any():
            g.plot(column=col, ax=a, legend=True, cmap="viridis", edgecolor="white", linewidth=0.3,
                   missing_kwds={"color": "lightgrey"})
        a.set_title(tit)
        a.set_axis_off()
    fig.tight_layout()
    fig.savefig(SAIDA / "_controle/etl_03_mapa.png", dpi=110)
    plt.close(fig)

    print("\nArquivos gravados:")
    for f in ("distrito_social.parquet", "setores_censitarios.parquet", "subprefeituras.parquet"):
        print(f"  Infraestrutura-Cidade/GEOSAMPA/{f} ({(DESTINO / f).stat().st_size / 1e6:.2f} MB)")
    print("  _controle/etl_03_mapa.png")
    print("Colunas de distrito_social:", list(out.columns))


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/etl_03_relatorio.txt"):
        main()
