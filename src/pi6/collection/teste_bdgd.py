# Célula 2 — Colab: teste dos códigos de conjunto BDGD × interrupções ANEEL (somente leitura)
import re
import zipfile

import geopandas as gpd
import pandas as pd
import polars as pl
import pyogrio

from pi6.config import RAIZ  # caminhos: ver pi6/config.py

pd.set_option("display.width", 250)
pd.set_option("display.max_columns", 30)

PASTA_BDGD = RAIZ / "Energia" / "Aneel" / "BDGD"
PASTA_INTERR = next(p for p in (RAIZ / "Energia" / "Aneel").iterdir()
                    if p.is_dir() and p.name.lower().startswith("interrup"))


def normalizar(codigo):
    """Compara códigos como texto: sem espaços, sem '.0' e sem zeros à esquerda."""
    s = str(codigo).strip()
    if s.endswith(".0"):
        s = s[:-2]
    return s.lstrip("0") or "0"


def primeira_coluna(colunas, candidatas, contem=None):
    for c in candidatas:
        if c in colunas:
            return c
    if contem:
        for c in colunas:
            if contem in c.upper():
                return c
    return None


# -----------------------------------------------------------------------------
# 1. Camada CONJ de cada BDGD (lida direto do .zip, sem descompactar)
# -----------------------------------------------------------------------------
def abrir_conj(zip_path):
    with zipfile.ZipFile(zip_path) as z:
        gdbs = sorted({n.split(".gdb/")[0] + ".gdb" for n in z.namelist() if ".gdb/" in n})
    if not gdbs:
        raise ValueError(f"Nenhum .gdb dentro de {zip_path.name}")

    caminho = f"/vsizip/{zip_path}/{gdbs[0]}"
    camadas = [nome for nome, _ in pyogrio.list_layers(caminho)]
    conj = [c for c in camadas if c.upper() == "CONJ"] or [c for c in camadas if "CONJ" in c.upper()]

    print(f"\n{zip_path.name}")
    print(f"  .gdb: {gdbs[0]} | {len(camadas)} camadas")
    print("  Camadas:", ", ".join(sorted(camadas)))
    if not conj:
        raise ValueError("Camada CONJ não encontrada")

    gdf = gpd.read_file(caminho, layer=conj[0], engine="pyogrio")
    col_cod = primeira_coluna(gdf.columns, ["COD_ID", "COD_CONJ", "CONJ"])
    col_nome = primeira_coluna(gdf.columns, ["NOME", "NOM"], contem="NOM")
    print(f"  Camada usada: {conj[0]} | {len(gdf)} polígonos | CRS: {gdf.crs}")
    print(f"  Colunas: {list(gdf.columns)}")
    print(f"  Coluna de código: {col_cod} | coluna de nome: {col_nome}")
    print(gdf.drop(columns="geometry").head(5).to_string(index=False))
    if col_cod is None:
        raise ValueError("Não encontrei a coluna de código do conjunto — veja a lista de colunas acima")
    return gdf, col_cod, col_nome


bdgd = {}
for z in sorted(PASTA_BDGD.glob("*.zip")):
    m = re.search(r"(\d{4})-12-31", z.name)
    rotulo = m.group(1) if m else z.stem
    bdgd[rotulo] = abrir_conj(z)

if not bdgd:
    raise SystemExit(f"Nenhum .zip encontrado em {PASTA_BDGD}")

# -----------------------------------------------------------------------------
# 2. Conjuntos da Enel SP nas interrupções (2017–2025, formato antigo)
# -----------------------------------------------------------------------------
interr = {}
for f in sorted(PASTA_INTERR.glob("*.parquet")):
    lf = pl.scan_parquet(f)
    if "IdeConjuntoUnidadeConsumidora" not in lf.collect_schema().names():
        print(f"(pulado: formato novo) {f.name}")
        continue
    ano = int(re.search(r"(\d{4})", f.name).group(1))
    interr[ano] = (lf.filter(pl.col("SigAgente").str.strip_chars() == "ELETROPAULO")
                     .group_by("IdeConjuntoUnidadeConsumidora")
                     .agg(pl.len().alias("interrupcoes"),
                          pl.col("DscConjuntoUnidadeConsumidora").first().alias("nome"))
                     .collect()
                     .to_pandas())
    interr[ano]["cod"] = interr[ano]["IdeConjuntoUnidadeConsumidora"].map(normalizar)

# -----------------------------------------------------------------------------
# 3. Quantos conjuntos (e quantas interrupções) encontram par na BDGD
# -----------------------------------------------------------------------------
codigos_bdgd = {rot: set(g[c].map(normalizar)) for rot, (g, c, _) in bdgd.items()}

linhas = []
for ano, df in sorted(interr.items()):
    linha = {"ano": ano, "conjuntos_enel_sp": len(df), "interrupcoes": int(df["interrupcoes"].sum())}
    for rot, cods in codigos_bdgd.items():
        bate = df["cod"].isin(cods)
        linha[f"conj_batem_{rot}"] = int(bate.sum())
        linha[f"%interr_{rot}"] = round(100 * df.loc[bate, "interrupcoes"].sum() / max(linha["interrupcoes"], 1), 1)
    linhas.append(linha)

print("\n=== Correspondência de códigos: interrupções Enel SP × BDGD ===")
print(pd.DataFrame(linhas).to_string(index=False))

# -----------------------------------------------------------------------------
# 4. Conferência pelos nomes (código igual + nome parecido = mesma coisa)
# -----------------------------------------------------------------------------
for rot, (g, col_cod, col_nome) in bdgd.items():
    ano_ref = min(interr, key=lambda a: abs(a - int(rot))) if rot.isdigit() else max(interr)
    base = g.drop(columns="geometry").copy()
    base["cod"] = base[col_cod].map(normalizar)
    cols = ["cod"] + ([col_nome] if col_nome else [])
    junto = interr[ano_ref].merge(base[cols], on="cod", how="left")

    print(f"\n=== BDGD {rot} × interrupções {ano_ref}: amostra de nomes ===")
    mostrar = ["cod", "nome"] + ([col_nome] if col_nome else []) + ["interrupcoes"]
    print(junto.dropna(subset=[col_nome] if col_nome else ["cod"])
               .sort_values("interrupcoes", ascending=False)[mostrar].head(15).to_string(index=False))

    sem_par = junto[~junto["cod"].isin(codigos_bdgd[rot])]
    print(f"\nSem par na BDGD {rot}: {len(sem_par)} conjuntos. Exemplos:")
    print(sem_par.sort_values("interrupcoes", ascending=False)[["cod", "nome", "interrupcoes"]]
                 .head(10).to_string(index=False))
