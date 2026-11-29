# =============================================================================
# PI 6 — Teste exploratório da rede elétrica (BDGD) × interrupções ANEEL
# Onde executar: Google Colab (Drive montado). Somente leitura.
#
# Parte 1: o que existe nas camadas de rede da BDGD (quantidade, campos, amostras)
# Parte 2: os alimentadores e subestações das interrupções da Enel SP batem
#          com os circuitos (CTMT) e subestações (SUB) da BDGD?
#
# Relatório: PI6_processado/_controle/teste_rede_relatorio.txt
# =============================================================================
import re
import unicodedata
import zipfile

import pandas as pd
import polars as pl
import pyogrio

from pi6.config import CANDIDATAS, CONTROLE, RAIZ  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pd.set_option("display.width", 220)
pd.set_option("display.max_columns", 30)
pd.set_option("display.max_colwidth", 40)

SAIDA = CONTROLE

# Camadas de rede de interesse (nomes do modelo BDGD). As que não existirem são ignoradas.
CAMADAS_REDE = ["CTMT", "SUB", "SSDMT", "SSDBT", "SSDAT", "UNTRMT", "UNTRD", "UNTRAT", "UNTRS",
                "UNSEMT", "UNSEBT", "UNCRMT", "EQTRMT", "PONNOT", "RAMLIG", "BAR", "UCBT", "UCMT", "PNT", "PT"]
CHAVES = ["CTMT", "SUB", "CONJ", "UNI_TR_MT", "UNI_TR_D", "PN_CON", "PAC"]   # campos que ligam camadas
AMOSTRA = 50_000          # linhas lidas das camadas grandes para ver os valores dos campos
ANOS_TESTE = {2019: [2018, 2019], 2021: [2020, 2021, 2022, 2023, 2024, 2025]}


def norm(txt):
    """Padroniza códigos/nomes para comparar: maiúsculas, sem acento, sem espaço/hífen/ponto."""
    if txt is None or (isinstance(txt, float) and pd.isna(txt)):
        return ""
    s = unicodedata.normalize("NFKD", str(txt)).encode("ascii", "ignore").decode()
    s = re.sub(r"[\s\-_./]", "", s.upper())
    return s.lstrip("0") or s


def caminho_gdb(zip_path):
    with zipfile.ZipFile(zip_path) as z:
        gdbs = sorted({n.split(".gdb/")[0] + ".gdb" for n in z.namelist() if ".gdb/" in n})
    return f"/vsizip/{zip_path}/{gdbs[0]}"


# ============================================================================= PARTE 1
def explorar_bdgd(zip_path):
    gdb = caminho_gdb(zip_path)
    camadas = {nome: geom for nome, geom in pyogrio.list_layers(gdb)}
    print(f"\n{'=' * 100}\n{zip_path.name}")
    print(f"Todas as camadas ({len(camadas)}):")
    linhas = []
    for nome in sorted(camadas):
        info = pyogrio.read_info(gdb, layer=nome)
        linhas.append({"camada": nome, "registros": info["features"],
                       "geometria": info.get("geometry_type") or "tabela", "campos": len(info["fields"])})
    print(pd.DataFrame(linhas).to_string(index=False))

    dados, ligacoes = {}, []
    base = {re.sub(r"_TAB$", "", n.upper()): n for n in camadas}       # UCBT_tab -> UCBT
    for alvo in CAMADAS_REDE:
        if alvo not in base:
            continue
        nome = base[alvo]
        info = pyogrio.read_info(gdb, layer=nome)
        n = info["features"]
        grande = n > AMOSTRA
        df = pyogrio.read_dataframe(gdb, layer=nome, read_geometry=False,
                                    max_features=AMOSTRA if grande else None)
        print(f"\n--- {nome}: {n:,} registros | geometria: {info.get('geometry_type') or 'tabela'}"
              + (f" | amostra de {AMOSTRA:,} para os valores" if grande else ""))
        print(f"    campos: {list(info['fields'])}")
        tem = [c for c in CHAVES if c in info["fields"]]
        ligacoes.append({"camada": nome, "registros": n, "geometria": info.get("geometry_type") or "tabela",
                         "chaves": ", ".join(tem)})
        print(df.head(3).to_string(index=False))
        # Campos com poucos valores distintos (tipos, classes, códigos de instalação...)
        for c in df.columns:
            nu = df[c].nunique(dropna=True)
            if 1 < nu <= 15:
                vc = df[c].value_counts(dropna=False).head(15)
                print(f"    [{c}] {nu} valores: " + ", ".join(f"{k} ({v})" for k, v in vc.items()))
        if alvo in ("CTMT", "SUB"):
            dados[alvo] = pyogrio.read_dataframe(gdb, layer=nome, read_geometry=False)
    print("\nResumo — camadas de rede e campos de ligação (CTMT = circuito/alimentador):")
    print(pd.DataFrame(ligacoes).to_string(index=False) if ligacoes else "  nenhuma camada de rede encontrada")
    return dados


# ============================================================================= PARTE 2
def interrupcoes_enel(ano):
    pasta = next(p for p in (RAIZ / "Energia" / "Aneel").iterdir()
                 if p.is_dir() and p.name.lower().startswith("interrup"))
    f = pasta / f"interrupcoes-energia-eletrica-{ano}.parquet"
    if not f.exists():
        return None
    return (pl.scan_parquet(f)
            .filter(pl.col("SigAgente").str.strip_chars() == "ELETROPAULO")
            .group_by("DscAlimentadorSubestacao", "DscSubestacaoDistribuicao")
            .agg(pl.len().alias("interrupcoes"))
            .collect().to_pandas())


def taxa(valores_interr, pesos, conjunto_bdgd):
    bate = valores_interr.isin(conjunto_bdgd)
    distintos = valores_interr[bate].nunique() / max(valores_interr.nunique(), 1)
    ponderado = pesos[bate].sum() / max(pesos.sum(), 1)
    return distintos, ponderado


def testar_correspondencia(versao, dados):
    ctmt, sub = dados.get("CTMT"), dados.get("SUB")
    if ctmt is None:
        print(f"\nBDGD {versao}: camada CTMT não encontrada — teste de alimentador impossível")
        return
    # Candidatos de código na BDGD
    cand_alim = {}
    for col in ("COD_ID", "NOM", "NOME"):
        if col in ctmt.columns:
            cand_alim[f"CTMT.{col}"] = set(ctmt[col].map(norm)) - {""}
    if "SUB" in ctmt.columns and "COD_ID" in ctmt.columns:
        cand_alim["CTMT.SUB+COD_ID"] = set(ctmt["SUB"].map(norm) + ctmt["COD_ID"].map(norm)) - {""}
    if "SUB" in ctmt.columns and "NOM" in ctmt.columns:
        cand_alim["CTMT.SUB+NOM"] = set(ctmt["SUB"].map(norm) + ctmt["NOM"].map(norm)) - {""}
    cand_sub = {}
    if sub is not None:
        for col in ("COD_ID", "NOM", "NOME"):
            if col in sub.columns:
                cand_sub[f"SUB.{col}"] = set(sub[col].map(norm)) - {""}

    print(f"\n{'=' * 100}\nCORRESPONDÊNCIA — BDGD {versao}  (CTMT: {len(ctmt):,} circuitos"
          + (f", SUB: {len(sub):,} subestações)" if sub is not None else ")"))
    print("Exemplos na BDGD  CTMT:", ctmt.head(5)[[c for c in ("COD_ID", "NOM", "SUB") if c in ctmt.columns]].to_dict("records"))
    if sub is not None:
        print("                  SUB :", sub.head(5)[[c for c in ("COD_ID", "NOM") if c in sub.columns]].to_dict("records"))

    for ano in ANOS_TESTE[versao]:
        df = interrupcoes_enel(ano)
        if df is None or df.empty:
            continue
        alim = df["DscAlimentadorSubestacao"].map(norm)
        subs = df["DscSubestacaoDistribuicao"].map(norm)
        combo = subs + alim
        print(f"\n  Interrupções {ano}: {df['interrupcoes'].sum():,} | "
              f"{alim.nunique():,} alimentadores distintos | {subs.nunique():,} subestações distintas")
        print("   exemplos alimentador:", df["DscAlimentadorSubestacao"].dropna().unique()[:8].tolist())
        print("   exemplos subestação :", df["DscSubestacaoDistribuicao"].dropna().unique()[:8].tolist())

        melhor = (None, 0)
        for rotulo, conjunto in cand_alim.items():
            for nome_lado, lado in (("alimentador", alim), ("subestação+alimentador", combo)):
                d, p = taxa(lado, df["interrupcoes"], conjunto)
                if p > 0.01 or d > 0.01:
                    print(f"   {nome_lado:>24} × {rotulo:<16}: {d:6.1%} dos distintos | {p:6.1%} das interrupções")
                if p > melhor[1]:
                    melhor = ((nome_lado, rotulo), p)
        for rotulo, conjunto in cand_sub.items():
            d, p = taxa(subs, df["interrupcoes"], conjunto)
            print(f"   {'subestação':>24} × {rotulo:<16}: {d:6.1%} dos distintos | {p:6.1%} das interrupções")

        if melhor[0]:
            lado, rotulo = melhor[0]
            serie = alim if lado == "alimentador" else combo
            sem = df[~serie.isin(cand_alim[rotulo])].sort_values("interrupcoes", ascending=False)
            print(f"   -> melhor combinação: {lado} × {rotulo} ({melhor[1]:.1%} das interrupções)")
            print("   sem par (maiores):", sem.head(8)[["DscAlimentadorSubestacao", "DscSubestacaoDistribuicao", "interrupcoes"]].to_dict("records"))
        else:
            print("   -> nenhuma combinação bateu. Comparar os exemplos acima para achar o formato.")


def main():
    assert RAIZ.exists(), f"Pasta não encontrada. Tentei: {[str(p) for p in CANDIDATAS]}"
    zips = sorted((RAIZ / "Energia" / "Aneel").rglob("Enel_SP_390_*.zip"))
    for z in zips:
        versao = int(re.search(r"_(\d{4})-12-31", z.name).group(1))
        dados = explorar_bdgd(z)
        if versao in ANOS_TESTE:
            testar_correspondencia(versao, dados)


if __name__ == "__main__":
    with relatorio(SAIDA / "teste_rede_relatorio.txt"):
        main()
