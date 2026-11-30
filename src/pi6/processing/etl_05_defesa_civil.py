# =============================================================================
# PI 6 — ETL 05: ocorrências da Defesa Civil (GeoSampa) por distrito, 2018–2025
# Onde executar: Google Colab, depois da Seção 0 e do ETL 01. Nova seção 3.6 do notebook.
#
# Lê (somente leitura):
#   PI6/Infraestrutura e Cidade/GeoSampa/SIRGAS_GPKG_riscoocorrencia.zip (1 GeoPackage por ano)
#   PI6_processado/Infraestrutura-Cidade/GEOSAMPA/distritos.parquet          (ETL 01)
#   PI6_processado/Energia/ANEEL/conjuntos_enelsp.parquet                    (ETL 01)
#   opcionais, só para conferência: distrito_social (ETL 03), inmet_diario (ETL 04),
#   interrupcoes_enelsp_sp (ETL 02)
# Grava:
#   PI6_processado/Infraestrutura-Cidade/GEOSAMPA/ocorrencias_defesa_civil.parquet
#       1 linha por ocorrência: data, tipo, distrito, conjunto (versão da BDGD do ano), x/y e lon/lat
#   PI6_processado/_controle/etl_05_relatorio.txt
# Nada vai ao R2.
# =============================================================================
import datetime as dt
import re
import unicodedata
import zipfile

import geopandas as gpd
import pandas as pd
import polars as pl
import pyogrio
import shapely

from pi6.config import RAIZ, SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)
pl.Config.set_tbl_rows(30)
pl.Config.set_tbl_width_chars(200)

DESTINO = SAIDA / "Infraestrutura-Cidade" / "GEOSAMPA"
ZIP = RAIZ / "Infraestrutura e Cidade" / "GeoSampa" / "SIRGAS_GPKG_riscoocorrencia.zip"
ANOS = range(2018, 2026)
VIGENCIA = {2019: (2018, 2019), 2021: (2020, 2025)}       # a mesma regra dos ETLs 01, 01b e 02
CRS_METRICO = 31983
DIAS_PICO = ["2023-11-03", "2024-10-11", "2025-12-10"]


def norm(s):
    if s is None or (isinstance(s, float) and pd.isna(s)):
        return None
    return unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode().upper().strip()


def versao_do_ano(ano):
    return next((v for v, (i, f) in VIGENCIA.items() if i <= ano <= f), None)


# ----------------------------------------------------------------------------- leitura
def ler_ocorrencias():
    with zipfile.ZipFile(ZIP) as z:
        gpkgs = sorted(n for n in z.namelist() if n.lower().endswith(".gpkg"))
    partes = []
    for nome in gpkgs:
        m = re.search(r"(\d{4})\.gpkg$", nome)
        if not m or int(m.group(1)) not in ANOS:
            continue
        ano_arq = int(m.group(1))
        g = pyogrio.read_dataframe(f"/vsizip/{ZIP}/{nome}")
        g = g.set_crs(CRS_METRICO, allow_override=False) if g.crs is None else g.to_crs(CRS_METRICO)
        g["geometry"] = shapely.force_2d(g.geometry.values)        # pontos 3D com medida -> 2D
        cols = {c.lower(): c for c in g.columns}
        sub = cols.get("subprefeit") or cols.get("subpreit")
        df = gpd.GeoDataFrame({
            "id_ocorrencia": g[cols["name"]].astype(str) if "name" in cols else pd.NA,
            "data": pd.to_datetime(g[cols["data"]].astype(str).str[:10], format="%Y-%m-%d", errors="coerce"),
            "tipo": g[cols["ocorrencia"]].map(norm),
            "subprefeitura_origem": g[sub].map(norm) if sub else pd.NA,
            "arquivo_ano": ano_arq,
        }, geometry=g.geometry, crs=CRS_METRICO)
        print(f"  {nome}: {len(df):,} ocorrências | datas inválidas: {df['data'].isna().sum()}")
        partes.append(df)
    return gpd.GeoDataFrame(pd.concat(partes, ignore_index=True), crs=CRS_METRICO)


# ----------------------------------------------------------------------------- localização
def localizar(o):
    distritos = gpd.read_parquet(DESTINO / "distritos.parquet").to_crs(CRS_METRICO)
    j = gpd.sjoin(o, distritos[["cd_distrito", "nm_distrito", "geometry"]], how="left", predicate="within")
    j = j[~j.index.duplicated(keep="first")].drop(columns="index_right")
    falta = j["cd_distrito"].isna()
    if falta.any():   # ponto exatamente na divisa ou poucos metros fora: distrito mais próximo até 100 m
        n = gpd.sjoin_nearest(j.loc[falta, ["geometry"]], distritos[["cd_distrito", "nm_distrito", "geometry"]],
                              how="left", max_distance=100)
        n = n[~n.index.duplicated(keep="first")]
        j.loc[falta, "cd_distrito"], j.loc[falta, "nm_distrito"] = n["cd_distrito"], n["nm_distrito"]
    print(f"  Dentro de um distrito: {(~falta).sum():,} | pelo mais próximo (≤ 100 m): "
          f"{(falta & j['cd_distrito'].notna()).sum():,} | sem distrito: {j['cd_distrito'].isna().sum():,}")

    # Conjunto da Enel SP pela versão da BDGD do ano
    arq_c = SAIDA / "Energia/ANEEL/conjuntos_enelsp.parquet"
    j["versao_bdgd"] = j["data"].dt.year.map(versao_do_ano)
    j["cod_conjunto"] = pd.NA
    if arq_c.exists():
        conj = gpd.read_parquet(arq_c).to_crs(CRS_METRICO)
        for v in sorted(j["versao_bdgd"].dropna().unique()):
            sel = j["versao_bdgd"] == v
            cv = conj[conj["versao_bdgd"] == v][["cod_conjunto", "geometry"]]
            k = gpd.sjoin(j.loc[sel, ["geometry"]], cv, how="left", predicate="within")
            k = k[~k.index.duplicated(keep="first")]
            j.loc[sel, "cod_conjunto"] = k["cod_conjunto"]
        print(f"  Com conjunto da Enel SP: {j['cod_conjunto'].notna().mean():.1%}")
    ll = j.geometry.to_crs(4326)
    j["x"], j["y"] = j.geometry.x.round(1), j.geometry.y.round(1)
    j["lon"], j["lat"] = ll.x.round(6), ll.y.round(6)
    return j


# ----------------------------------------------------------------------------- conferências
def conferencias(o: pl.DataFrame):
    print(f"\n{'=' * 90}\nOCORRÊNCIAS POR ANO E TIPO")
    print(o.group_by("ano", "tipo").len().pivot(on="tipo", index="ano", values="len").sort("ano"))
    print(f"Registros com o mesmo id e data repetidos: {o.select('id_ocorrencia', 'data').is_duplicated().sum():,} | "
          f"ano da data diferente do ano do arquivo: {o.filter(pl.col('ano') != pl.col('arquivo_ano')).height:,}")
    print("\nQuedas de árvore por mês (soma 2018–2025):")
    print(o.filter(pl.col("tipo") == "QUEDA DE ARVORE").group_by("mes").len().sort("mes"))

    arq_s = DESTINO / "distrito_social.parquet"
    if arq_s.exists():
        s = pl.read_parquet(arq_s).select("cd_distrito", "nm_distrito", "populacao", "area_km2")
        q = (o.filter(pl.col("tipo") == "QUEDA DE ARVORE").group_by("cd_distrito").len()
               .join(s, on="cd_distrito")
               .with_columns((pl.col("len") / pl.col("area_km2") / len(ANOS)).round(1).alias("quedas_km2_ano"),
                             (pl.col("len") / pl.col("populacao") * 1e4 / len(ANOS)).round(2).alias("quedas_10mil_hab_ano")))
        print("\n10 distritos com MAIS quedas de árvore por km² por ano:")
        print(q.sort("quedas_km2_ano", descending=True).select("nm_distrito", "len", "quedas_km2_ano", "quedas_10mil_hab_ano").head(10))
        print("10 distritos com MENOS quedas de árvore por km² por ano:")
        print(q.sort("quedas_km2_ano").select("nm_distrito", "len", "quedas_km2_ano", "quedas_10mil_hab_ano").head(10))

    # calendário completo: dias sem ocorrência entram com zero (senão a correlação fica enviesada)
    cal = pl.DataFrame({"data": pl.date_range(dt.date(ANOS.start, 1, 1), dt.date(ANOS.stop - 1, 12, 31), "1d", eager=True)})
    dia = cal.join(o.group_by("data").agg(
        (pl.col("tipo") == "QUEDA DE ARVORE").sum().alias("quedas"),
        (pl.col("tipo") == "ALAGAMENTO").sum().alias("alagamentos"),
        pl.len().alias("ocorrencias")), on="data", how="left").with_columns(
        pl.col("quedas", "alagamentos", "ocorrencias").fill_null(0))
    arq_i = SAIDA / "Clima/INMET/inmet_diario_sp.parquet"
    if arq_i.exists():
        inm = pl.read_parquet(arq_i).filter(pl.col("estacao") == "CIDADE").select("data", "chuva_total_mm", "rajada_max_ms")
        dia = dia.join(inm, on="data", how="left")
    arq_c = SAIDA / "Energia/ANEEL/interrupcoes_enelsp_sp.parquet"
    if arq_c.exists():
        chi = (pl.scan_parquet(arq_c).group_by(pl.col("dt_inicio").dt.date().alias("data"))
                 .agg((pl.col("chi").sum() / 1e6).round(2).alias("chi_milhoes")).collect())
        dia = dia.join(chi, on="data", how="left")
    print(f"\n{'=' * 90}\nCONFERÊNCIA POR DIA (NÃO é resultado final)")
    print("15 dias com MAIS quedas de árvore:")
    print(dia.sort("quedas", descending=True).head(15))
    print("Dias de pico de CHI (ETL 02):")
    print(dia.filter(pl.col("data").is_in([dt.date.fromisoformat(x) for x in DIAS_PICO])).sort("data"))
    for col in ("rajada_max_ms", "chuva_total_mm", "chi_milhoes"):
        if col in dia.columns:
            r = dia.select(pl.corr("quedas", col, method="spearman")).item()
            print(f"Spearman quedas × {col}: {r:.2f}")


# ----------------------------------------------------------------------------- execução
def main():
    assert ZIP.exists(), f"Arquivo não encontrado: {ZIP}"
    assert (DESTINO / "distritos.parquet").exists(), "distritos.parquet não encontrado — rode o ETL 01 antes"
    print(f"Origem: {ZIP}\nDestino: {DESTINO}\n")
    o = ler_ocorrencias()
    total = len(o)
    o = o[o["data"].notna() & o["data"].dt.year.isin(list(ANOS))].copy()
    print(f"\nOcorrências 2018–2025 com data válida: {len(o):,} de {total:,}")
    o = localizar(o)

    df = pl.from_pandas(pd.DataFrame(o.drop(columns="geometry"))).with_columns(
        pl.col("data").cast(pl.Date), pl.col("data").cast(pl.Date).dt.year().alias("ano"),
        pl.col("data").cast(pl.Date).dt.month().alias("mes"),
        pl.col("cod_conjunto").cast(pl.Utf8), pl.col("versao_bdgd").cast(pl.Int32))
    df = df.select("id_ocorrencia", "data", "ano", "mes", "tipo", "cd_distrito", "nm_distrito",
                   "subprefeitura_origem", "cod_conjunto", "versao_bdgd", "x", "y", "lon", "lat", "arquivo_ano")
    conferencias(df)

    DESTINO.mkdir(parents=True, exist_ok=True)
    df.write_parquet(DESTINO / "ocorrencias_defesa_civil.parquet", compression="zstd")
    f = DESTINO / "ocorrencias_defesa_civil.parquet"
    print(f"\nArquivo gravado: Infraestrutura-Cidade/GEOSAMPA/{f.name} ({f.stat().st_size / 1e6:.2f} MB, {df.height:,} linhas)")
    print("Colunas:", df.columns)


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/etl_05_relatorio.txt"):
        main()
