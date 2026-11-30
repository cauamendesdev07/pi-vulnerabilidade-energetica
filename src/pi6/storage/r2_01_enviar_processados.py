# =============================================================================
# PI 6 — Fase 3, passo 1: enviar os parquets processados para o Cloudflare R2
# Onde executar: Google Colab, depois da Seção 0 (0.2). Nova seção 5.1 do notebook.
#
# Lê (somente leitura): PI6_processado/**/*.parquet (ETLs 01 a 08)
# Grava:
#   PI6_processado/Infraestrutura-Cidade/GEOSAMPA/distritos_geojson.parquet
#       contorno dos distritos em WGS84 (GeoJSON em texto), para os mapas do Superset
#   R2: processed/<area>/<provedor>/<dataset>.parquet   (mesmo caminho de PI6_processado)
#       processed/_anterior/...   a versão anterior de um arquivo que mudou (uma só)
#       metadata/manifesto_processados.csv
#   PI6_processado/_controle/manifesto_processados.csv e r2_01_relatorio.txt
#
# Regras:
#   - DRY_RUN = True só mostra o plano. Troque para False para enviar.
#   - Arquivo igual ao que já está no R2 (mesmo SHA-256) não é enviado de novo.
#   - Arquivo diferente: a versão do R2 é copiada para processed/_anterior/ antes da troca.
#   - Cada envio é conferido (tamanho + SHA-256 gravado no objeto).
# Credenciais: Secrets do Colab (R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET).
# =============================================================================
import csv
import hashlib
import io
import json
import sys
from datetime import datetime, timezone

try:
    import boto3
except ImportError:                                  # nem todo ambiente do Colab traz o boto3
    import subprocess
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "boto3"], check=True)
    import boto3
import geopandas as gpd
import pyarrow.parquet as pq
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import ClientError
from google.colab import userdata
from shapely.geometry import mapping

from pi6.config import SAIDA  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

DRY_RUN = True                      # True = só mostra o plano. False = envia.

PREFIXO = "processed"
MANIFESTO_R2 = "metadata/manifesto_processados.csv"
MANIFESTO_LOCAL = SAIDA / "_controle" / "manifesto_processados.csv"
LIMITE_R2_GB = 10                   # plano gratuito
COLUNAS = ["r2_key", "arquivo_local", "bytes", "linhas", "colunas", "sha256", "acao", "verificacao",
           "data_envio"]

s3 = boto3.client(
    "s3",
    endpoint_url=f"https://{userdata.get('R2_ACCOUNT_ID')}.r2.cloudflarestorage.com",
    aws_access_key_id=userdata.get("R2_ACCESS_KEY_ID"),
    aws_secret_access_key=userdata.get("R2_SECRET_ACCESS_KEY"),
    region_name="auto",
    config=Config(request_checksum_calculation="when_required",
                  response_checksum_validation="when_required"),
)
BUCKET = userdata.get("R2_BUCKET")
TRANSFER = TransferConfig(multipart_threshold=100 * 1024**2, multipart_chunksize=64 * 1024**2)


# ----------------------------------------------------------------------------- preparo
def gerar_geojson_distritos():
    """Contorno dos distritos em lon/lat, simplificado (~10 m), como texto GeoJSON."""
    origem = SAIDA / "Infraestrutura-Cidade/GEOSAMPA/distritos.parquet"
    destino = SAIDA / "Infraestrutura-Cidade/GEOSAMPA/distritos_geojson.parquet"
    g = gpd.read_parquet(origem, columns=["cd_distrito", "nm_distrito", "geometry"]).to_crs(4326)
    g["geometry"] = g.geometry.simplify(0.0001, preserve_topology=True)
    g["geojson"] = [json.dumps(mapping(x), separators=(",", ":")) for x in g.geometry]
    df = g.drop(columns="geometry")
    df.to_parquet(destino, index=False)
    print(f"distritos_geojson.parquet: {len(df)} distritos, {df['geojson'].str.len().sum() / 1e6:.2f} MB de GeoJSON")


def sha256(caminho):
    h = hashlib.sha256()
    with open(caminho, "rb") as f:
        for bloco in iter(lambda: f.read(8 * 1024**2), b""):
            h.update(bloco)
    return h.hexdigest()


def remoto(key):
    try:
        return s3.head_object(Bucket=BUCKET, Key=key)
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def montar_plano():
    plano = []
    for arq in sorted(p for p in SAIDA.rglob("*.parquet") if "_controle" not in p.parts):
        rel = arq.relative_to(SAIDA).as_posix()
        meta = pq.read_metadata(arq)
        item = {"r2_key": f"{PREFIXO}/{rel}", "arquivo_local": rel, "bytes": arq.stat().st_size,
                "linhas": meta.num_rows, "colunas": meta.num_columns, "sha256": sha256(arq)}
        r = remoto(item["r2_key"])
        if r is None:
            item["acao"] = "novo"
        elif r.get("Metadata", {}).get("sha256") == item["sha256"]:
            item["acao"] = "igual"
        else:
            item["acao"] = "atualizar"
        plano.append(item)
    return plano


# ----------------------------------------------------------------------------- envio
def enviar(item):
    key = item["r2_key"]
    if item["acao"] == "atualizar":
        s3.copy_object(Bucket=BUCKET, Key=f"{PREFIXO}/_anterior/{item['arquivo_local']}",
                       CopySource={"Bucket": BUCKET, "Key": key}, MetadataDirective="COPY")
    s3.upload_file(str(SAIDA / item["arquivo_local"]), BUCKET, key, Config=TRANSFER,
                   ExtraArgs={"ContentType": "application/vnd.apache.parquet",
                              "Metadata": {"sha256": item["sha256"], "linhas": str(item["linhas"])}})
    r = remoto(key)
    ok = (r is not None and r["ContentLength"] == item["bytes"]
          and r.get("Metadata", {}).get("sha256") == item["sha256"])
    item["verificacao"] = "ok" if ok else "FALHOU"
    item["data_envio"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return ok


def uso_bucket():
    total = 0
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
        total += sum(o["Size"] for o in pagina.get("Contents", []))
    return total


def gravar_manifesto(plano):
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=COLUNAS, extrasaction="ignore")
    w.writeheader()
    w.writerows(plano)
    MANIFESTO_LOCAL.parent.mkdir(parents=True, exist_ok=True)
    MANIFESTO_LOCAL.write_text(buf.getvalue(), encoding="utf-8")
    s3.put_object(Bucket=BUCKET, Key=MANIFESTO_R2, Body=buf.getvalue().encode("utf-8"), ContentType="text/csv")
    print(f"\nManifesto: {MANIFESTO_LOCAL} e r2://{BUCKET}/{MANIFESTO_R2}")


# ----------------------------------------------------------------------------- execução
def main():
    print(f"Origem: {SAIDA}\nDestino: r2://{BUCKET}/{PREFIXO}/ | DRY_RUN = {DRY_RUN}\n")
    gerar_geojson_distritos()
    plano = montar_plano()
    print(f"\n{'ação':<10} {'MB':>8} {'linhas':>12}  chave no R2")
    for i in plano:
        print(f"{i['acao']:<10} {i['bytes'] / 1e6:>8.2f} {i['linhas']:>12,}  {i['r2_key']}")
    a_enviar = [i for i in plano if i["acao"] != "igual"]
    mb = sum(i["bytes"] for i in a_enviar) / 1e6
    total_mb = sum(i["bytes"] for i in plano) / 1e6
    uso = uso_bucket() / 1e9
    print(f"\nArquivos: {len(plano)} | a enviar: {len(a_enviar)} ({mb:.1f} MB) | "
          f"iguais: {len(plano) - len(a_enviar)} | total processado: {total_mb:.1f} MB")
    print(f"Uso atual do bucket: {uso:.2f} GB de {LIMITE_R2_GB} GB")
    assert uso + mb / 1e3 * 2 < LIMITE_R2_GB, "Envio passaria do limite gratuito do R2"

    if DRY_RUN:
        print("\nDRY_RUN = True: nada foi enviado. Confira o plano e troque para False.")
        return
    falhas = []
    for i in plano:
        if i["acao"] == "igual":
            i["verificacao"], i["data_envio"] = "igual (não reenviado)", ""
            continue
        if not enviar(i):
            falhas.append(i["r2_key"])
        print(f"  {i['verificacao']:<7} {i['r2_key']}")
    gravar_manifesto(plano)
    print(f"Uso do bucket depois do envio: {uso_bucket() / 1e9:.2f} GB")
    assert not falhas, f"Falha na verificação: {falhas}"
    print("\nTodos os arquivos conferidos (tamanho + SHA-256).")


if __name__ == "__main__":
    with relatorio(SAIDA / "_controle/r2_01_relatorio.txt"):
        assert SAIDA.exists(), f"Pasta não encontrada: {SAIDA}"
        main()
