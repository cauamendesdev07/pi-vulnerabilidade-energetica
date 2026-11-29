# =============================================================================
# PI 6 — Perfil dos arquivos novos (Ouvidoria ANEEL, manifestações, GeoSampa)
# Onde executar: Google Colab, depois da Seção 0. Somente leitura.
# Relatório: PI6_processado/_controle/perfil_novos_relatorio.txt
# =============================================================================
import unicodedata

import polars as pl
import pyogrio

from pi6.config import CONTROLE, RAIZ  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(30)
pl.Config.set_tbl_cols(12)
pl.Config.set_tbl_width_chars(220)
pl.Config.set_fmt_str_lengths(80)

SAIDA = CONTROLE
ENEL = r"ELETROPAULO|ENEL SP|ENEL DISTRIBUICAO SAO PAULO"


def norm(col):
    """Texto em maiúsculas e sem acento, para comparar nomes."""
    return pl.col(col).map_elements(
        lambda s: unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().upper().strip() if s else s,
        return_dtype=pl.Utf8)


def com_norm(df, col, alias):
    """Normaliza só os valores distintos (rápido) e junta de volta."""
    mapa = df.select(col).unique().drop_nulls().with_columns(norm(col).alias(alias))
    return df.join(mapa, on=col, how="left")


def ler_csv(caminho):
    for enc in ("utf8", "latin1"):
        try:
            return pl.read_csv(caminho, separator=";", infer_schema_length=0, encoding=enc), enc
        except Exception:
            continue
    raise RuntimeError(f"não consegui ler {caminho}")


def pasta_reclamacoes():
    return next((p for p in RAIZ.iterdir() if p.is_dir() and p.name.lower().startswith("reclama")), None)


# ----------------------------------------------------------------------------- Ouvidoria ANEEL
def ouvidoria():
    print(f"{'=' * 100}\nOUVIDORIA ANEEL (reclamações registradas na ANEEL)")
    base = pasta_reclamacoes()
    arquivos = sorted(base.rglob("ouvidoria-aneel-*.csv")) if base else []
    resumo, partes = [], []
    for arq in arquivos:
        df, enc = ler_csv(arq)
        df = df.rename({c: c.lstrip("﻿") for c in df.columns})
        df = com_norm(com_norm(df, "SigAgente", "_ag"), "NomMunicipio", "_mun")
        enel_nomes = [a for a in df["_ag"].unique().to_list() if a and any(k in a for k in ENEL.split("|"))]
        sub = df.filter(pl.col("_ag").str.contains(ENEL))
        cap = sub.filter((pl.col("CodigoMunicipio").str.strip_chars() == "3550308") | (pl.col("_mun") == "SAO PAULO"))
        qtd = cap["NumQtdReclamacoesDia"].cast(pl.Float64, strict=False).sum()
        datas = cap["DtCriacao"].drop_nulls()
        resumo.append({"arquivo": arq.name, "encoding": enc, "linhas": df.height, "linhas_enel_sp": sub.height,
                       "linhas_capital": cap.height, "reclamacoes_capital": qtd,
                       "data_min": datas.min() if datas.len() else None,
                       "data_max": datas.max() if datas.len() else None,
                       "nomes_enel": ", ".join(enel_nomes)})
        partes.append(cap.select("NomCategoria", "NomSubCategoria", "NomTipologia", "NumQtdReclamacoesDia",
                                 "DtCriacao", "DscSituacao", "NomDecisao").with_columns(pl.lit(arq.name).alias("arq")))
    if not resumo:
        print("Nenhum arquivo ouvidoria-aneel-*.csv encontrado")
        return
    print(pl.DataFrame(resumo))
    tudo = pl.concat(partes, how="vertical_relaxed").with_columns(
        pl.col("NumQtdReclamacoesDia").cast(pl.Float64, strict=False))
    print("\nExemplos de DtCriacao:", tudo["DtCriacao"].drop_nulls().head(5).to_list())
    for col in ("NomCategoria", "NomSubCategoria", "NomTipologia", "NomDecisao"):
        print(f"\nEnel SP na capital — {col} (todas as datas):")
        print(tudo.group_by(col).agg(pl.col("NumQtdReclamacoesDia").sum().alias("reclamacoes"), pl.len().alias("linhas"))
                  .sort("reclamacoes", descending=True).head(25))


# ----------------------------------------------------------------------------- manifestações 2026
def manifestacoes():
    print(f"\n{'=' * 100}\nMANIFESTAÇÕES 1º E 2º NÍVEIS DA DISTRIBUIDORA")
    base = pasta_reclamacoes()
    for arq in sorted(base.rglob("manifestacoes-*.parquet")) if base else []:
        lf = pl.scan_parquet(arq)
        print(arq.name, "| colunas:", lf.collect_schema().names())
        ag = lf.select(pl.col("SigAgente").str.strip_chars()).unique().collect()["SigAgente"].to_list()
        print("Agentes com ENEL/ELETRO no nome:", [a for a in ag if a and ("ENEL" in a.upper() or "ELETRO" in a.upper())])
        print(lf.filter(pl.col("SigAgente").str.to_uppercase().str.contains("ENEL SP|ELETROPAULO"))
                .group_by("NomMunicipio", "AnoCompetencia", "MesCompetencia").agg(pl.len())
                .sort("len", descending=True).head(10).collect())
        print(lf.filter(pl.col("SigAgente").str.to_uppercase().str.contains("ENEL SP|ELETROPAULO"))
                .group_by("DscManifestacao").agg(pl.col("QtdManifestacoesRecebidas").sum())
                .sort("QtdManifestacoesRecebidas", descending=True).head(15).collect())


# ----------------------------------------------------------------------------- GeoSampa novos
def geosampa():
    print(f"\n{'=' * 100}\nGEOSAMPA — camadas novas (sem geometria, só atributos)")
    gs = RAIZ / "Infraestrutura e Cidade" / "GeoSampa"
    alvos = {
        "indice_paulista_vulnerabilidadesocial.geojson": ["an_censo_demografico", "an_vulnerabilidade_social",
                                                          "nm_indice_vulnerabilidade_social", "dc_tipo_situacao"],
        "habita2geosampa_habi_favela2geosampa.geojson": ["propriedade_area", "anoimplant"],
        "risco_hidrologico.geojson": ["tx_grau_risco_hidrologico", "tx_tipo_processo"],
        "subprefeitura.geojson": [],
    }
    for nome, cols in alvos.items():
        arq = gs / nome
        if not arq.exists():
            print(f"\n{nome}: não encontrado")
            continue
        df = pl.from_pandas(pyogrio.read_dataframe(arq, read_geometry=False))
        print(f"\n--- {nome}: {df.height:,} feições | colunas: {df.columns}")
        for c in cols:
            if c in df.columns:
                print(df.group_by(c).len().sort("len", descending=True).head(12))
        if nome.startswith("indice_paulista"):
            print("População total:", df["qt_populacao"].cast(pl.Float64, strict=False).sum(),
                  "| domicílios:", df["qt_domicilio"].cast(pl.Float64, strict=False).sum(),
                  "| distritos distintos:", df["nm_distrito"].n_unique())
            print(df.group_by("nm_indice_vulnerabilidade_social").agg(
                pl.col("qt_populacao").cast(pl.Float64, strict=False).sum().alias("populacao"), pl.len().alias("setores"))
                .sort("populacao", descending=True))
        if nome.startswith("habita2"):
            print("Domicílios em favelas (tot_domicilio):", df["tot_domicilio"].cast(pl.Float64, strict=False).sum())
        if nome.startswith("subprefeitura"):
            print(df.select("cd_subprefeitura", "nm_subprefeitura", "sg_subprefeitura").head(5))
    for nome in ("mancha_inundacao_5.geojson", "mancha_inundacao_25.geojson", "mancha_inundacao_100.geojson"):
        arq = gs / nome
        if arq.exists():
            info = pyogrio.read_info(arq)
            print(f"\n{nome}: {info['features']:,} polígonos | campos: {list(info['fields'])}")


if __name__ == "__main__":
    with relatorio(SAIDA / "perfil_novos_relatorio.txt"):
        ouvidoria()
        manifestacoes()
        geosampa()
