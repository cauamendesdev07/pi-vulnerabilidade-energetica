# Colab — baixa Distritos e Quedas de Árvore do GeoSampa (WFS oficial) direto para o Drive (camada RAW)
import json
import re
from datetime import date

import pandas as pd
import requests

from pi6.config import RAIZ  # caminhos: ver pi6/config.py

DESTINO = RAIZ / "Infraestrutura e Cidade" / "GeoSampa"
DESTINO.mkdir(parents=True, exist_ok=True)

WFS = "http://wfs.geosampa.prefeitura.sp.gov.br/geoserver/geoportal/wfs"
HOJE = date.today().isoformat()
CAMADAS = {                      # trecho do nome da camada -> nome do arquivo
    "distrito_municipal": "distrito_municipal",
    "queda_arvore": "queda_arvore",
}


# 1. Descobrir os nomes exatos das camadas no servidor
cap = requests.get(WFS, params={"service": "WFS", "version": "2.0.0", "request": "GetCapabilities"},
                   timeout=120)
cap.raise_for_status()
nomes = re.findall(r"<(?:wfs:)?Name>([^<]+)</(?:wfs:)?Name>", cap.text)
print(f"{len(nomes)} camadas no WFS do GeoSampa")


def achar(trecho):
    exatos = [n for n in nomes if n.split(":")[-1].lower() == trecho]
    parecidos = [n for n in nomes if trecho in n.lower()]
    escolha = (exatos or parecidos or [None])[0]
    print(f"  '{trecho}': encontradas {parecidos} -> usando {escolha}")
    if escolha is None:
        raise SystemExit(f"Camada com '{trecho}' não encontrada no WFS")
    return escolha


# 2. Baixar em páginas (o servidor pode limitar o número de feições por pedido)
def baixar(typename, pagina=5000):
    feicoes, inicio, crs = [], 0, None
    while True:
        r = requests.get(WFS, timeout=300, params={
            "service": "WFS", "version": "2.0.0", "request": "GetFeature",
            "typeNames": typename, "outputFormat": "application/json",
            "count": pagina, "startIndex": inicio})
        r.raise_for_status()
        if "json" not in r.headers.get("Content-Type", ""):
            raise SystemExit(f"Resposta inesperada do servidor:\n{r.text[:800]}")
        lote = r.json()
        crs = crs or lote.get("crs")
        novas = lote.get("features", [])
        feicoes.extend(novas)
        print(f"    {len(feicoes)} feições baixadas")
        if len(novas) < pagina:
            break
        inicio += pagina

    ids = [f.get("id") for f in feicoes]
    repetidas = len(ids) - len(set(ids))
    if repetidas:
        print(f"    ATENÇÃO: {repetidas} feições repetidas entre páginas (verificar antes de usar)")
    return {"type": "FeatureCollection", "crs": crs, "features": feicoes}


# 3. Salvar o GeoJSON como veio + um arquivo de metadados ao lado
existentes = [b for b in CAMADAS.values() if (DESTINO / f"{b}_{HOJE}.geojson").exists()]
if existentes:
    raise SystemExit(f"Já baixado hoje: {existentes} — não vou sobrescrever")

resumo = {}
for trecho, base in CAMADAS.items():
    typename = achar(trecho)
    dados = baixar(typename)
    arquivo = DESTINO / f"{base}_{HOJE}.geojson"
    arquivo.write_text(json.dumps(dados, ensure_ascii=False), encoding="utf-8")
    (DESTINO / f"{base}_{HOJE}.meta.json").write_text(json.dumps({
        "fonte": "GeoSampa (WFS oficial)", "url": WFS, "camada": typename,
        "data_download": HOJE, "feicoes": len(dados["features"]), "crs": dados["crs"],
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"  Salvo: {arquivo.relative_to(RAIZ)} ({arquivo.stat().st_size / 1e6:.1f} MB)\n")
    resumo[base] = pd.DataFrame([f["properties"] for f in dados["features"]])

# 4. Conferência rápida
d = resumo["distrito_municipal"]
print(f"Distritos: {len(d)} registros | colunas: {list(d.columns)}")

a = resumo["queda_arvore"]
print(f"\nQuedas de árvore: {len(a)} registros | colunas: {list(a.columns)}")
col_data = next((c for c in a.columns if c.lower() == "dt_ocorrencia"), None)
if col_data:
    # GeoServer costuma devolver datas como "2013-01-15Z": usar só os 10 primeiros caracteres
    datas = pd.to_datetime(a[col_data].astype(str).str[:10], format="%Y-%m-%d", errors="coerce")
    print(f"Período: {datas.min()} a {datas.max()} | datas inválidas: {datas.isna().sum()}")
    print("\nOcorrências por ano:")
    print(datas.dt.year.value_counts().sort_index().to_string())
