# =============================================================================
# PI 6 — Inventário completo do Drive + classificação (o que vai para o R2)
# Onde executar: Google Colab (Célula 1: pip install + montar o Drive)
# Somente leitura: nada é alterado, movido ou enviado.
#
# Saídas (no Meu Drive):
#   inventario_PI6.txt        -> relatório detalhado, arquivo por arquivo
#   inventario_PI6.csv        -> uma linha por arquivo, com a classificação
# =============================================================================
import re
import zipfile
from collections import defaultdict
from pathlib import Path

import pandas as pd
import polars as pl
import pyogrio

from pi6.config import CANDIDATAS, RAIZ  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pl.Config.set_tbl_cols(-1)
pl.Config.set_tbl_width_chars(220)
pd.set_option("display.width", 220)
pd.set_option("display.max_columns", 20)

SAIDA_TXT = RAIZ.parent / "inventario_PI6.txt"
SAIDA_CSV = RAIZ.parent / "inventario_PI6.csv"

ANO_INI, ANO_FIM = 2018, 2025          # período processado no MVP
ESTACOES = ("A701", "A771")            # INMET: Mirante e Interlagos

DATASETS_MVP = {
    1: "processed/Infraestrutura-Cidade/GEOSAMPA/distritos.parquet",
    2: "processed/Energia/ANEEL/conjuntos_enelsp.parquet",
    3: "processed/Energia/ANEEL/conjunto_distrito.parquet (derivado de 1 + 2)",
    4: "processed/Energia/ANEEL/interrupcoes_enelsp_sp.parquet",
    5: "processed/Energia/ANEEL/ocorrencias_enelsp_sp.parquet",
    6: "processed/Energia/ANEEL/dec_fec_enelsp.parquet",
    7: "processed/Clima/INMET/inmet_horario_sp.parquet",
    8: "processed/Infraestrutura-Cidade/GEOSAMPA/ocorrencias_defesa_civil.parquet",
}


# =============================================================================
# 1. Classificação: para onde vai cada arquivo
# =============================================================================
def anos(nome):
    return [int(a) for a in re.findall(r"(?<!\d)(20\d{2}|19\d{2})(?!\d)", nome)]


def classificar(rel, nome):
    """Devolve (destino, dataset_mvp, motivo)."""
    n, a = nome.lower(), anos(nome)
    ano = a[0] if a else None
    no_periodo = ano is not None and ANO_INI <= ano <= ANO_FIM

    if n.startswith("interrupcoes-energia-eletrica"):
        if ano == 2017:
            return "NÃO USAR", "", "2017 não tem Eletropaulo"
        if ano and ano > ANO_FIM:
            return "FASE 2", "", "formato novo (2026), exige harmonização"
        return ("R2 (MVP)", 4, "recorte Enel SP + conjuntos da capital") if no_periodo else ("FORA DO PERÍODO", "", "")
    if n.startswith("ocorrencias-emergenciais"):
        if ano and ano > ANO_FIM:
            return "FASE 2", "", "formato novo (2026), exige harmonização"
        return ("R2 (MVP)", 5, "recorte Enel SP + tempos de atendimento") if no_periodo else ("FORA DO PERÍODO", "", "")
    if n.startswith("indicadores-continuidade"):
        cobre = bool(a) and max(a) >= ANO_INI
        return ("R2 (MVP)", 6, "DEC/FEC mensal da Enel SP") if cobre else ("FORA DO PERÍODO", "", "anos anteriores a 2018")
    if n.startswith("enel_sp_390") and ".gdb" in n:
        return "R2 (MVP)", 2, "camada CONJ (polígonos dos conjuntos)"
    if re.fullmatch(r"(19|20)\d{2}\.zip", n) and "inmet" in rel.lower():
        return ("R2 (MVP)", 7, "extrair só A701/A771") if no_periodo else ("FORA DO PERÍODO", "", "")
    if n.startswith("distrito_municipal") and n.endswith(".geojson"):
        return "R2 (MVP)", 1, "malha de distritos"
    if "riscoocorrencia" in n:
        return "R2 (MVP)", 8, "ocorrências Defesa Civil (usar 2018–2025)"
    if "queda_arvore" in n and ("v2" in n or n.endswith(".geojson")):
        return "REDUNDANTE", "", "repete 2026 do GeoPackage riscoocorrencia"
    if re.match(r"risco_ocorrencia_(alagamento|deslizamento|inundacao)", n):
        return "REDUNDANTE", "", "repete 2026 do GeoPackage riscoocorrencia"
    if n.startswith("dicionario") or (n.startswith("dm-") and n.endswith(".pdf")):
        return "DOCUMENTAÇÃO", "", "dicionário de dados"
    if n.endswith(".meta.json") or n.startswith("queda-de-arvores"):
        return "DOCUMENTAÇÃO", "", "metadados / dicionário de dados"
    if any(k in n for k in ("mancha_inundacao", "risco_hidrologico", "declividade", "drenagem", "bacia_hidrografica")):
        return "FASE 2", "", "característica fixa do território (hidrologia/relevo)"
    if "vulnerabilidadesocial" in n or "favela" in n or n.startswith("subprefeitura"):
        return "A AVALIAR", "", "candidato ao MVP (vulnerabilidade social / dimensão) — ver perfil_novos"
    if "carta" in n or "solo_mole" in n or "risco_geologico" in n:
        return "FASE 2", "", "característica fixa do território"
    if "avaliacao-canais" in n:
        return "NÃO USAR", "", "pesquisa de satisfação do SP156"
    if "sp156" in rel.lower() or re.search(r"arquivo-?final|trimestre", n):
        return "FASE 2", "", "SP156: pedidos de poda/remoção (risco percebido)"
    if "precipitacao" in n:
        return "FASE 2", "", "contexto climático mensal (cidade inteira)"
    if "pluviometro" in n:
        return "A AVALIAR", "", "localização de pluviômetros, ainda não analisado"
    if n.startswith("manifestacoes-1-2-niveis"):
        return "FASE 2", "", "manifestações na distribuidora: só 2026"
    if n.startswith("ouvidoria-aneel"):
        return "A AVALIAR", "", "candidato ao MVP (reclamações na ANEEL por município/dia) — ver perfil_novos"
    if "reclama" in rel.lower():
        return "A AVALIAR", "", "nova seção Reclamações e Percepção, ainda não analisada"
    return "REVISAR", "", "não reconhecido pelas regras"


# =============================================================================
# 2. Perfil de cada tipo de arquivo
# =============================================================================
def contar_linhas(caminho):
    total = 0
    with open(caminho, "rb") as f:
        for bloco in iter(lambda: f.read(16 * 1024**2), b""):
            total += bloco.count(b"\n")
    return total


def periodo_texto(serie):
    d = pd.to_datetime(serie.astype(str).str.slice(0, 10), errors="coerce", format="mixed", dayfirst=False)
    d = d.dropna()
    return f"{d.min().date()} a {d.max().date()}" if len(d) else ""


def perfil_parquet(caminho):
    lf = pl.scan_parquet(caminho)
    schema = lf.collect_schema()
    linhas = lf.select(pl.len()).collect().item()
    cols_data = [c for c in schema if c.lower().startswith(("dat", "dth"))
                 and "geracao" not in c.lower()]
    periodo = ""
    if cols_data:
        c = cols_data[0]
        r = lf.select(pl.col(c).min().alias("a"), pl.col(c).max().alias("b")).collect()
        periodo = f"{str(r['a'][0])[:10]} a {str(r['b'][0])[:10]}"
    enel = None
    for c in ("SigAgente", "NomAgente", "NomAgenteRegulado"):
        if c in schema:
            enel = lf.filter(pl.col(c).cast(pl.Utf8).str.to_uppercase().str.contains("ELETROPAULO")) \
                     .select(pl.len()).collect().item()
            break
    print(f"  Linhas: {linhas:,} | colunas ({len(schema)}): {list(schema)}")
    print(f"  Período ({cols_data[0] if cols_data else '-'}): {periodo or '-'}")
    if enel is not None:
        print(f"  Registros da Enel SP (Eletropaulo): {enel:,}")
    return {"linhas": linhas, "periodo": periodo, "detalhe": f"Enel SP: {enel:,}" if enel is not None else ""}


def perfil_csv(caminho):
    with open(caminho, "rb") as f:
        cabeca = f.read(20000)
    try:
        texto, enc = cabeca.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        texto, enc = cabeca.decode("latin-1"), "latin-1"
    primeira = texto.splitlines()[0] if texto else ""
    sep = max([";", ",", "\t", "|"], key=primeira.count)
    colunas = [c.strip().strip('"') for c in primeira.split(sep)]
    linhas = max(contar_linhas(caminho) - 1, 0)
    print(f"  Linhas (aprox.): {linhas:,} | encoding: {enc} | separador: {sep!r}")
    print(f"  Colunas ({len(colunas)}): {colunas}")
    if linhas == 1_048_575:
        print("  ATENÇÃO: exatamente o limite do Excel — arquivo provavelmente truncado")
    return {"linhas": linhas, "periodo": "", "detalhe": f"{len(colunas)} colunas"}


def perfil_geo(caminho_gdal, rotulo=""):
    """Lê uma camada vetorial (GeoJSON, GPKG, SHP, também dentro de zip via /vsizip/)."""
    df = pyogrio.read_dataframe(caminho_gdal)
    cols = [c for c in df.columns if c != "geometry"]
    datas = [c for c in cols if re.search(r"(^dt|^data|date)", c.lower())]
    periodo = periodo_texto(df[datas[0]]) if datas else ""
    tipos = ""
    col_tipo = next((c for c in cols if c.lower() in ("ocorrencia", "dc_tipo_oc", "dc_tipo_ocorrencia")), None)
    if col_tipo:
        tipos = "; ".join(f"{k}: {v}" for k, v in df[col_tipo].value_counts().items())
    crs = df.crs.to_epsg() if df.crs else None
    print(f"  {rotulo}{len(df):,} feições | EPSG:{crs} | geometria: {df.geom_type.value_counts().to_dict()}")
    print(f"    colunas: {cols}")
    if periodo:
        print(f"    período ({datas[0]}): {periodo}")
    if tipos:
        print(f"    tipos: {tipos}")
    return len(df), periodo, tipos


def perfil_zip(caminho):
    with zipfile.ZipFile(caminho) as z:
        nomes = [n for n in z.namelist() if not n.endswith("/")]
    exts = defaultdict(int)
    for n in nomes:
        exts[Path(n).suffix.lower()] += 1
    print(f"  {len(nomes)} arquivos dentro: {dict(exts)}")
    vsi = f"/vsizip/{caminho}"

    # INMET: CSVs por estação
    inmet = [n for n in nomes if Path(n).name.upper().startswith("INMET_")]
    if inmet:
        cap = [Path(n).name for n in inmet if any(f"_{e}_" in n for e in ESTACOES)]
        print(f"  INMET: {len(inmet)} estações no Brasil | capital: {cap or 'nenhuma'}")
        return {"linhas": None, "periodo": "", "detalhe": f"capital: {len(cap)} estação(ões)"}

    # File Geodatabase (BDGD)
    gdbs = sorted({n.split(".gdb/")[0] + ".gdb" for n in nomes if ".gdb/" in n})
    if gdbs:
        camadas = [c for c, _ in pyogrio.list_layers(f"{vsi}/{gdbs[0]}")]
        conj = next((c for c in camadas if c.upper() == "CONJ"), None)
        print(f"  Geodatabase: {gdbs[0]} | {len(camadas)} camadas")
        n_conj = None
        if conj:
            n_conj = pyogrio.read_info(f"{vsi}/{gdbs[0]}", layer=conj)["features"]
            print(f"  Camada CONJ: {n_conj} polígonos")
        return {"linhas": n_conj, "periodo": "", "detalhe": f"{len(camadas)} camadas; CONJ: {n_conj}"}

    # Shapefiles / GeoPackages / GeoJSON dentro do zip
    vetores = [n for n in nomes if n.lower().endswith((".shp", ".gpkg", ".geojson"))]
    if vetores:
        total, periodos = 0, []
        for n in sorted(vetores):
            qtd, per, _ = perfil_geo(f"{vsi}/{n}", rotulo=f"{Path(n).name}: ")
            total += qtd
            if per:
                periodos.append(per)
        periodo = f"{periodos[0].split(' a ')[0]} a {periodos[-1].split(' a ')[-1]}" if periodos else ""
        return {"linhas": total, "periodo": periodo, "detalhe": f"{len(vetores)} camada(s) vetorial(is)"}

    if exts.get(".xml"):
        print("  Só metadados (XML)")
        return {"linhas": None, "periodo": "", "detalhe": "metadados"}
    return {"linhas": None, "periodo": "", "detalhe": ""}


def perfil_excel(caminho):
    xls = pd.ExcelFile(caminho)
    for aba in xls.sheet_names:
        df = pd.read_excel(xls, sheet_name=aba, header=None)
        print(f"  Aba '{aba}': {df.shape[0]} linhas × {df.shape[1]} colunas")
        print(df.head(6).to_string(max_colwidth=30))
    return {"linhas": None, "periodo": "", "detalhe": f"{len(xls.sheet_names)} aba(s)"}


def perfil(caminho):
    ext = caminho.suffix.lower()
    if ext == ".parquet":
        return perfil_parquet(caminho)
    if ext == ".csv":
        return perfil_csv(caminho)
    if ext == ".zip":
        return perfil_zip(caminho)
    if ext in (".geojson", ".gpkg", ".shp"):
        qtd, per, tipos = perfil_geo(str(caminho))
        return {"linhas": qtd, "periodo": per, "detalhe": tipos[:120]}
    if ext in (".xls", ".xlsx"):
        return perfil_excel(caminho)
    print("  (apenas listado)")
    return {"linhas": None, "periodo": "", "detalhe": ""}


# =============================================================================
# 3. Execução
# =============================================================================
def secao(rel):
    partes = rel.split("/")
    return "/".join(partes[:2]) if len(partes) > 2 else partes[0]


def main():
    assert RAIZ.exists(), f"Pasta não encontrada. Tentei: {[str(p) for p in CANDIDATAS]}"
    print(f"Raiz: {RAIZ}\n")
    arquivos = [f for f in sorted(RAIZ.rglob("*")) if f.is_file()]
    linhas_csv = []

    for i, f in enumerate(arquivos, 1):
        rel = f.relative_to(RAIZ).as_posix()
        tamanho = f.stat().st_size / 1e6
        destino, ds, motivo = classificar(rel, f.name)
        print("=" * 100)
        print(f"[{i}/{len(arquivos)}] {rel} | {tamanho:.1f} MB")
        print(f"  -> {destino}" + (f" | dataset {ds}: {DATASETS_MVP[ds]}" if ds else "") + (f" | {motivo}" if motivo else ""))
        try:
            p = perfil(f)
        except Exception as e:
            print(f"  ERRO ao ler: {type(e).__name__}: {e}")
            p = {"linhas": None, "periodo": "", "detalhe": f"ERRO: {type(e).__name__}"}
        linhas_csv.append({"secao": secao(rel), "arquivo": rel, "formato": f.suffix.lower().lstrip("."),
                           "tamanho_mb": round(tamanho, 1), "linhas": p["linhas"], "periodo": p["periodo"],
                           "destino": destino, "dataset_mvp": ds, "motivo": motivo, "detalhe": p["detalhe"]})

    df = pd.DataFrame(linhas_csv)
    df.to_csv(SAIDA_CSV, index=False, encoding="utf-8-sig")

    print("\n" + "=" * 100 + "\nRESUMO POR SEÇÃO E DESTINO")
    resumo = df.groupby(["secao", "destino"]).agg(arquivos=("arquivo", "count"), mb=("tamanho_mb", "sum")).reset_index()
    print(resumo.to_string(index=False))

    print("\n" + "=" * 100 + "\nCHECKLIST DOS DATASETS DO MVP (R2)")
    for ds, alvo in DATASETS_MVP.items():
        if ds == 3:
            ok = (df["dataset_mvp"] == 1).any() and (df["dataset_mvp"] == 2).any()
            print(f"  [{'OK' if ok else 'FALTA'}] {ds}. {alvo}")
            continue
        fontes = df[df["dataset_mvp"] == ds]
        status = "OK" if len(fontes) else "FALTA"
        print(f"  [{status}] {ds}. {alvo} — {len(fontes)} arquivo(s) de origem")
        for _, r in fontes.iterrows():
            print(f"         · {r['arquivo']} ({r['periodo'] or r['detalhe']})")

    revisar = df[df["destino"].isin(["REVISAR", "A AVALIAR"])]
    if len(revisar):
        print("\nARQUIVOS PARA REVISAR / AVALIAR:")
        for _, r in revisar.iterrows():
            print(f"  · {r['arquivo']} — {r['motivo']}")

    anos_dec = df[df["dataset_mvp"] == 6]["arquivo"].str.findall(r"(20\d{2})").sum()
    if anos_dec and max(map(int, anos_dec)) < ANO_FIM:
        print(f"\nAVISO: DEC/FEC só vai até {max(map(int, anos_dec))} — falta baixar 2020 em diante")


if __name__ == "__main__":
    with relatorio(SAIDA_TXT):
        main()
