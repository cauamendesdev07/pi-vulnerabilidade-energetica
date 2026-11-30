# =============================================================================
# PI 6 — ETL 01: base espacial (distritos, conjuntos da Enel SP, tabela-ponte)
# Onde executar: Google Colab, depois da Célula 1 (pip install + montar o Drive)
#
# Lê (somente leitura, do Drive):
#   PI6/Infraestrutura e Cidade/GeoSampa/distrito_municipal_*.geojson
#   PI6/Energia/Aneel/BDGD/Enel_SP_390_*.gdb.zip   (camada CONJ)
#
# Grava (no Drive, pasta separada dos originais):
#   PI6_processado/Infraestrutura-Cidade/GEOSAMPA/distritos.parquet       (GeoParquet)
#   PI6_processado/Energia/ANEEL/conjuntos_enelsp.parquet                  (GeoParquet)
#   PI6_processado/Energia/ANEEL/conjunto_distrito.parquet                 (tabela)
#   PI6_processado/_controle/etl_01_mapa.png                               (mapa para conferência)
#   PI6_processado/_controle/etl_01_relatorio.txt
# Nada é enviado ao R2.
# =============================================================================
import re
import zipfile

import geopandas as gpd
import matplotlib
import matplotlib.pyplot as plt
import pandas as pd
import pyogrio

from pi6.config import CANDIDATAS, RAIZ, SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

matplotlib.use("Agg")
pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)


CRS_METRICO = 31983                 # SIRGAS 2000 / UTM 23S — o mesmo do GeoSampa
AREA_MINIMA_KM2 = 0.001             # descarta "lascas" de borda menores que 1.000 m²

# Vigência de cada versão da BDGD (anos de interrupção que ela localiza).
# Base: teste de 28/11/2026 — conjuntos revisados em 2020; códigos de 2018–2019
# batem 100% com a BDGD 2019, e de 2020–2025 com a BDGD 2021.
VIGENCIA = {2019: (2018, 2019), 2021: (2020, 2025)}


# ----------------------------------------------------------------------------- 1. Distritos
def carregar_distritos():
    arquivos = sorted((RAIZ / "Infraestrutura e Cidade" / "GeoSampa").glob("distrito_municipal_*.geojson"))
    if not arquivos:
        raise SystemExit("Distritos não encontrados em Infraestrutura e Cidade/GeoSampa/")
    origem = arquivos[-1]
    d = gpd.read_file(origem)
    d = d.set_crs(CRS_METRICO, allow_override=False) if d.crs is None else d.to_crs(CRS_METRICO)
    d["geometry"] = d.geometry.make_valid()

    manter = {
        "cd_distrito_municipal": "cd_distrito",
        "nm_distrito_municipal": "nm_distrito",
        "sg_distrito_municipal": "sg_distrito",
        "cd_identificador_subprefeitura": "cd_subprefeitura",
        "cd_regiao_05": "cd_regiao_05", "nm_regiao_05": "nm_regiao_05",
        "cd_regiao_08": "cd_regiao_08", "nm_regiao_08": "nm_regiao_08",
    }
    faltando = [c for c in ("cd_distrito_municipal", "nm_distrito_municipal") if c not in d.columns]
    if faltando:
        raise SystemExit(f"Colunas esperadas ausentes nos distritos: {faltando}. Colunas: {list(d.columns)}")
    d = d[[c for c in manter if c in d.columns] + ["geometry"]].rename(columns=manter)
    d["nm_distrito"] = d["nm_distrito"].str.strip().str.upper()
    d["area_km2"] = d.geometry.area / 1e6
    centro = d.geometry.representative_point().to_crs(4326)
    d["lon"], d["lat"] = centro.x.round(6), centro.y.round(6)
    d["fonte"] = origem.name

    print(f"Distritos: {len(d)} | área total {d['area_km2'].sum():.1f} km² | origem: {origem.name}")
    if len(d) != 96:
        print(f"  ATENÇÃO: esperava 96 distritos, vieram {len(d)}")
    if d["cd_distrito"].duplicated().any():
        print("  ATENÇÃO: códigos de distrito duplicados")
    return d


# ----------------------------------------------------------------------------- 2. Conjuntos (BDGD)
def ler_conj(zip_path):
    with zipfile.ZipFile(zip_path) as z:
        gdbs = sorted({n.split(".gdb/")[0] + ".gdb" for n in z.namelist() if ".gdb/" in n})
    caminho = f"/vsizip/{zip_path}/{gdbs[0]}"
    camada = next(c for c, _ in pyogrio.list_layers(caminho) if c.upper() == "CONJ")
    g = pyogrio.read_dataframe(caminho, layer=camada)
    col_nome = next((c for c in ("NOME", "NOM") if c in g.columns), None)
    g = g.rename(columns={"COD_ID": "cod_conjunto", col_nome: "nm_conjunto"} if col_nome else {"COD_ID": "cod_conjunto"})
    g["cod_conjunto"] = g["cod_conjunto"].astype(str).str.strip().str.replace(r"\.0$", "", regex=True).str.lstrip("0")
    return g[["cod_conjunto", "nm_conjunto", "geometry"]] if col_nome else g[["cod_conjunto", "geometry"]]


def carregar_conjuntos(municipio):
    zips = sorted((RAIZ / "Energia" / "Aneel").rglob("Enel_SP_390_*.zip"))
    if not zips:
        raise SystemExit("BDGD (Enel_SP_390_*.zip) não encontrada dentro de Energia/Aneel/")
    partes = []
    for z in zips:
        versao = int(re.search(r"_(\d{4})-12-31", z.name).group(1))
        g = ler_conj(z).to_crs(CRS_METRICO)
        g["geometry"] = g.geometry.make_valid()
        g["versao_bdgd"] = versao
        if versao in VIGENCIA:
            g["ano_inicio"], g["ano_fim"] = VIGENCIA[versao]
        else:
            g["ano_inicio"], g["ano_fim"] = pd.NA, pd.NA
            print(f"  ATENÇÃO: BDGD {versao} sem vigência definida em VIGENCIA — defina antes de usar")
        g["area_km2"] = g.geometry.area / 1e6

        # Quanto de cada conjunto fica dentro da capital
        dentro = g.geometry.intersection(municipio).area / 1e6
        g["area_capital_km2"] = dentro
        g["frac_na_capital"] = (dentro / g["area_km2"]).clip(0, 1)
        g["fonte"] = z.name

        na_capital = g[g["area_capital_km2"] >= AREA_MINIMA_KM2].copy()
        inteiros = (na_capital["frac_na_capital"] > 0.999).sum()
        print(f"BDGD {versao}: {len(g)} conjuntos da Enel SP | {len(na_capital)} tocam a capital "
              f"({inteiros} inteiros dentro, {len(na_capital) - inteiros} na divisa)")
        partes.append(na_capital)
    c = gpd.GeoDataFrame(pd.concat(partes, ignore_index=True), crs=CRS_METRICO)
    duplic = c.duplicated(["versao_bdgd", "cod_conjunto"]).sum()
    if duplic:
        print(f"  ATENÇÃO: {duplic} códigos de conjunto repetidos dentro da mesma versão")
    return c


# ----------------------------------------------------------------------------- 3. Tabela-ponte
def tabela_ponte(conjuntos, distritos):
    cols_c = ["versao_bdgd", "ano_inicio", "ano_fim", "cod_conjunto", "area_km2", "geometry"]
    if "nm_conjunto" in conjuntos.columns:
        cols_c.insert(4, "nm_conjunto")
    cols_d = ["cd_distrito", "nm_distrito", "area_km2", "geometry"]
    inter = gpd.overlay(conjuntos[cols_c].rename(columns={"area_km2": "area_conjunto_km2"}),
                        distritos[cols_d].rename(columns={"area_km2": "area_distrito_km2"}),
                        how="intersection", keep_geom_type=True)
    inter["area_km2"] = inter.geometry.area / 1e6
    inter = inter[inter["area_km2"] >= AREA_MINIMA_KM2].copy()
    # frac_do_conjunto: parte do conjunto (inteiro) que cai no distrito -> usar para distribuir contagens
    # frac_do_distrito: parte do distrito coberta pelo conjunto
    inter["frac_do_conjunto"] = inter["area_km2"] / inter["area_conjunto_km2"]
    inter["frac_do_distrito"] = inter["area_km2"] / inter["area_distrito_km2"]
    ponte = pd.DataFrame(inter.drop(columns="geometry"))
    return ponte.sort_values(["versao_bdgd", "cod_conjunto", "frac_do_conjunto"], ascending=[True, True, False])


def conferencias(ponte, conjuntos, distritos):
    print("\nConferências da tabela-ponte:")
    for v, p in ponte.groupby("versao_bdgd"):
        soma_c = p.groupby("cod_conjunto")["frac_do_conjunto"].sum()
        ref = conjuntos[conjuntos["versao_bdgd"] == v].set_index("cod_conjunto")["frac_na_capital"]
        dif = (soma_c - ref.reindex(soma_c.index)).abs().max()
        cobertura = p.groupby("cd_distrito")["frac_do_distrito"].sum()
        sem = set(distritos["cd_distrito"]) - set(cobertura.index)
        baixos = cobertura[cobertura < 0.98]
        n_dist = p.groupby("cod_conjunto")["cd_distrito"].nunique()
        print(f"  BDGD {v}: {len(p)} pares conjunto×distrito | {p['cod_conjunto'].nunique()} conjuntos | "
              f"{p['cd_distrito'].nunique()} distritos")
        print(f"    distritos por conjunto: mediana {n_dist.median():.0f}, máximo {n_dist.max()}")
        print(f"    soma das frações por conjunto = parte na capital? diferença máxima {dif:.4f}")
        print(f"    distritos sem nenhum conjunto: {len(sem)} {sorted(sem)[:10] if sem else ''}")
        if len(baixos):
            nomes = distritos.set_index("cd_distrito").loc[baixos.index, "nm_distrito"]
            print(f"    distritos cobertos < 98% pelos conjuntos: {len(baixos)}")
            print("     ", ", ".join(f"{n} ({c:.0%})" for n, c in zip(nomes, baixos)))
        else:
            print("    todos os distritos cobertos ≥ 98% pelos conjuntos")


def mapa(conjuntos, distritos, arquivo):
    versoes = sorted(conjuntos["versao_bdgd"].unique())
    fig, eixos = plt.subplots(1, len(versoes), figsize=(7 * len(versoes), 8))
    eixos = [eixos] if len(versoes) == 1 else eixos
    for ax, v in zip(eixos, versoes):
        c = conjuntos[conjuntos["versao_bdgd"] == v]
        c.plot(ax=ax, column="cod_conjunto", categorical=True, cmap="tab20", alpha=0.55, edgecolor="white", linewidth=0.4)
        distritos.boundary.plot(ax=ax, color="black", linewidth=0.5)
        ax.set_title(f"Conjuntos Enel SP (BDGD {v}) × distritos — {len(c)} conjuntos")
        ax.set_axis_off()
    fig.tight_layout()
    fig.savefig(arquivo, dpi=130)
    plt.close(fig)


# ----------------------------------------------------------------------------- execução
def main():
    assert RAIZ.exists(), f"Pasta não encontrada. Tentei: {[str(p) for p in CANDIDATAS]}"
    for sub in ("Infraestrutura-Cidade/GEOSAMPA", "Energia/ANEEL", "_controle"):
        (SAIDA / sub).mkdir(parents=True, exist_ok=True)
    print(f"Origem: {RAIZ}\nDestino: {SAIDA}\n")

    distritos = carregar_distritos()
    municipio = distritos.geometry.union_all() if hasattr(distritos.geometry, "union_all") else distritos.unary_union
    conjuntos = carregar_conjuntos(municipio)
    ponte = tabela_ponte(conjuntos, distritos)
    conferencias(ponte, conjuntos, distritos)

    print("\nMaiores conjuntos divididos entre distritos (amostra, BDGD mais recente):")
    v = ponte["versao_bdgd"].max()
    amostra = ponte[ponte["versao_bdgd"] == v]
    multi = amostra.groupby("cod_conjunto").filter(lambda x: len(x) > 1)
    cols = ["cod_conjunto"] + (["nm_conjunto"] if "nm_conjunto" in multi.columns else []) + \
           ["nm_distrito", "area_km2", "frac_do_conjunto"]
    print(multi[cols].head(12).round(3).to_string(index=False))

    distritos.to_parquet(SAIDA / "Infraestrutura-Cidade/GEOSAMPA/distritos.parquet", index=False)
    conjuntos.to_parquet(SAIDA / "Energia/ANEEL/conjuntos_enelsp.parquet", index=False)
    ponte.to_parquet(SAIDA / "Energia/ANEEL/conjunto_distrito.parquet", index=False)
    mapa(conjuntos, distritos, SAIDA / "_controle/etl_01_mapa.png")

    print("\nArquivos gravados:")
    for f in ("Infraestrutura-Cidade/GEOSAMPA/distritos.parquet", "Energia/ANEEL/conjuntos_enelsp.parquet",
              "Energia/ANEEL/conjunto_distrito.parquet", "_controle/etl_01_mapa.png"):
        p = SAIDA / f
        print(f"  {f} ({p.stat().st_size / 1e6:.2f} MB)")


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/etl_01_relatorio.txt"):
        main()
