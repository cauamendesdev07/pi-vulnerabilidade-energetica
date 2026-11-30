# =============================================================================
# PI 6 — Upload da camada RAW para o Cloudflare R2
# Onde executar: Google Colab (depois de montar o Drive)
#
# O que faz:
#   1. Percorre "PI 6" no Drive e seleciona os arquivos do escopo do MVP.
#   2. Do INMET, extrai dos ZIPs só os CSVs das estações da capital (A701, A771),
#      sem alterar o conteúdo.
#   3. Calcula MD5 e SHA-256 de cada arquivo.
#   4. Envia para raw/<area>/<provedor>/<arquivo>, SEM sobrescrever o que já existe.
#   5. Confere o upload (tamanho + MD5 quando possível + SHA-256 gravado no objeto).
#   6. Grava o manifesto (metadados) no Drive e em metadata/manifesto_raw.csv no R2.
#
# Segurança: comece com DRY_RUN = True (só lista o que seria enviado).
# Credenciais: Secrets do Colab (R2_ACCOUNT_ID, R2_ACCESS_KEY_ID,
#              R2_SECRET_ACCESS_KEY, R2_BUCKET). Nunca no código.
# =============================================================================

import csv
import hashlib
import io
import re
import zipfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import ClientError
from google.colab import userdata

from pi6.config import RAIZ  # caminhos: ver pi6/config.py

# -----------------------------------------------------------------------------
# Configuração
# -----------------------------------------------------------------------------
DRY_RUN = True                      # True = só mostra o plano. False = envia.

MANIFESTO_LOCAL = RAIZ.parent / "manifesto_raw_PI6.csv"
MANIFESTO_R2 = "metadata/manifesto_raw.csv"

ANO_INI, ANO_FIM = 2019, 2026       # escopo das séries anuais da ANEEL
ESTACOES_INMET = ("A701", "A771")   # Mirante e Interlagos
LIMITE_R2_GB = 10                   # plano gratuito

# Mapeamento: pasta no Drive -> destino no R2 + metadados da fonte.
# "pasta" é um trecho do caminho relativo, em minúsculas.
FONTES = [
    dict(pasta="energia/aneel/interrup", area="Energia", provedor="ANEEL",
         dataset="interrupcoes",
         url="https://dadosabertos.aneel.gov.br/dataset/interrupcoes-de-energia-eletrica-nas-redes-de-distribuicao"),
    dict(pasta="energia/aneel/ocorrenc", area="Energia", provedor="ANEEL",
         dataset="ocorrencias_emergenciais",
         url="https://dadosabertos.aneel.gov.br/dataset/ocorrencias-emergenciais-nas-redes-de-distribuicao"),
    dict(pasta="energia/aneel/indicador", area="Energia", provedor="ANEEL",
         dataset="dec_fec",
         url="https://dadosabertos.aneel.gov.br/dataset/indicadores-coletivos-de-continuidade-dec-e-fec"),
    dict(pasta="clima/inmet", area="Clima", provedor="INMET",
         dataset="historico_horario",
         url="https://portal.inmet.gov.br/dadoshistoricos"),
    dict(pasta="infraestrutura e cidade/sampanews", area="Infraestrutura-Cidade", provedor="SAMPANEWS",
         dataset="precipitacao_mensal",
         url="https://sampanews.sp.gov.br/web/licenciamento/w/desenvolvimento_urbano/dados_estatisticos/info_cidade/meio_ambiente/climatologia_e_atmosfera/333885"),
    dict(pasta="infraestrutura e cidade/geosampa", area="Infraestrutura-Cidade", provedor="GEOSAMPA",
         dataset="geosampa",
         url="https://metadados.geosampa.prefeitura.sp.gov.br/geonetwork/srv/eng/catalog.search#/home"),
]

COLUNAS_MANIFESTO = [
    "r2_key", "area", "provedor", "dataset", "arquivo", "formato", "periodo",
    "bytes", "md5", "sha256", "origem_drive", "membro_zip", "url_fonte",
    "data_coleta", "data_upload", "verificacao", "status",
]

# -----------------------------------------------------------------------------
# Conexão com o R2
# -----------------------------------------------------------------------------
s3 = boto3.client(
    "s3",
    endpoint_url=f"https://{userdata.get('R2_ACCOUNT_ID')}.r2.cloudflarestorage.com",
    aws_access_key_id=userdata.get("R2_ACCESS_KEY_ID"),
    aws_secret_access_key=userdata.get("R2_SECRET_ACCESS_KEY"),
    region_name="auto",
    # Checksums automáticos só quando exigidos (compatibilidade com R2);
    # a integridade é conferida por este script (tamanho/MD5/SHA-256).
    config=Config(request_checksum_calculation="when_required",
                  response_checksum_validation="when_required"),
)
BUCKET = userdata.get("R2_BUCKET")
TRANSFER = TransferConfig(multipart_threshold=100 * 1024**2,
                          multipart_chunksize=64 * 1024**2)


# -----------------------------------------------------------------------------
# Funções auxiliares
# -----------------------------------------------------------------------------
def anos_no_nome(nome):
    return [int(a) for a in re.findall(r"(?<!\d)(\d{4})(?!\d)", nome)]


def periodo(nome):
    anos = anos_no_nome(nome)
    if not anos:
        return ""
    return str(anos[0]) if min(anos) == max(anos) else f"{min(anos)}-{max(anos)}"


def nome_r2(nome):
    """Nome do objeto no R2: troca espaços por '_' (o nome original fica no manifesto)."""
    return re.sub(r"\s+", "_", nome.strip())


def dentro_do_escopo(fonte, arq):
    anos = anos_no_nome(arq.name)
    if fonte["dataset"] in ("interrupcoes", "ocorrencias_emergenciais"):
        return bool(anos) and ANO_INI <= anos[0] <= ANO_FIM
    if fonte["dataset"] == "dec_fec":
        return bool(anos) and max(anos) >= ANO_INI   # 2010-2019 entra; 2000-2009 não
    return True


def calcular_hashes(origem):
    """origem: Path (arquivo) ou bytes (membro extraído de ZIP)."""
    md5, sha = hashlib.md5(), hashlib.sha256()
    if isinstance(origem, bytes):
        md5.update(origem)
        sha.update(origem)
    else:
        with open(origem, "rb") as f:
            for bloco in iter(lambda: f.read(8 * 1024**2), b""):
                md5.update(bloco)
                sha.update(bloco)
    return md5.hexdigest(), sha.hexdigest()


def objeto_remoto(key):
    try:
        return s3.head_object(Bucket=BUCKET, Key=key)
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def uso_atual_bucket(prefixo=""):
    total = 0
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefixo):
        total += sum(o["Size"] for o in pagina.get("Contents", []))
    return total


# -----------------------------------------------------------------------------
# 1. Montar o plano de upload
# -----------------------------------------------------------------------------
def montar_plano():
    plano, ignorados = [], []
    for arq in sorted(p for p in RAIZ.rglob("*") if p.is_file()):
        rel = arq.relative_to(RAIZ).as_posix()
        fonte = next((f for f in FONTES if f["pasta"] in rel.lower()), None)
        if fonte is None:
            ignorados.append(f"[SEM FONTE MAPEADA] {rel}")
            continue

        base = dict(area=fonte["area"], provedor=fonte["provedor"], dataset=fonte["dataset"],
                    url_fonte=fonte["url"], origem_drive=rel,
                    data_coleta=datetime.fromtimestamp(arq.stat().st_mtime).date().isoformat())

        if fonte["provedor"] == "INMET" and arq.suffix.lower() == ".zip":
            with zipfile.ZipFile(arq) as z:
                for info in z.infolist():
                    nome = Path(info.filename).name
                    if any(f"_{cod}_" in nome for cod in ESTACOES_INMET):
                        plano.append({**base, "arquivo": nome, "membro_zip": info.filename,
                                      "bytes": info.file_size, "periodo": periodo(nome)})
        elif dentro_do_escopo(fonte, arq):
            plano.append({**base, "arquivo": arq.name, "membro_zip": "",
                          "bytes": arq.stat().st_size, "periodo": periodo(arq.name)})
        else:
            ignorados.append(f"[FORA DO ESCOPO] {rel}")

    for item in plano:
        item["formato"] = Path(item["arquivo"]).suffix.lower().lstrip(".")
        item["r2_key"] = f"raw/{item['area']}/{item['provedor']}/{nome_r2(item['arquivo'])}"

    chaves = Counter(i["r2_key"] for i in plano)
    duplicadas = [k for k, n in chaves.items() if n > 1]
    if duplicadas:
        raise ValueError(f"Chaves duplicadas no R2 (renomear antes de subir): {duplicadas}")
    return plano, ignorados


# -----------------------------------------------------------------------------
# 2. Enviar um item, sem sobrescrever, e verificar
# -----------------------------------------------------------------------------
def enviar(item):
    caminho = RAIZ / item["origem_drive"]
    dados = None
    if item["membro_zip"]:
        with zipfile.ZipFile(caminho) as z:
            dados = z.read(item["membro_zip"])

    md5, sha = calcular_hashes(dados if dados is not None else caminho)
    item.update(md5=md5, sha256=sha)

    existente = objeto_remoto(item["r2_key"])
    if existente is not None:
        mesmo = (existente["ContentLength"] == item["bytes"]
                 and existente.get("Metadata", {}).get("sha256") == sha)
        item["status"] = "JA_EXISTE_IDENTICO" if mesmo else "CONFLITO_NAO_SOBRESCRITO"
        item["verificacao"] = "comparado com objeto existente"
        return

    metadados = {"sha256": sha, "provedor": item["provedor"], "dataset": item["dataset"]}
    if dados is not None:
        s3.put_object(Bucket=BUCKET, Key=item["r2_key"], Body=dados, Metadata=metadados)
    else:
        s3.upload_file(str(caminho), BUCKET, item["r2_key"],
                       ExtraArgs={"Metadata": metadados}, Config=TRANSFER)

    # Verificação pós-upload
    remoto = objeto_remoto(item["r2_key"])
    etag = remoto["ETag"].strip('"')
    multipart = "-" in etag            # ETag de multipart não é o MD5 do arquivo
    ok = (remoto["ContentLength"] == item["bytes"]
          and remoto.get("Metadata", {}).get("sha256") == sha
          and (multipart or etag == md5))
    item["verificacao"] = "tamanho (multipart)" if multipart else "tamanho + md5"
    item["data_upload"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    item["status"] = "ENVIADO_OK" if ok else "FALHA_VERIFICACAO"


# -----------------------------------------------------------------------------
# 3. Manifesto (acumula execuções anteriores, chave = r2_key)
# -----------------------------------------------------------------------------
def salvar_manifesto(plano):
    linhas = {}
    if MANIFESTO_LOCAL.exists():
        with open(MANIFESTO_LOCAL, newline="", encoding="utf-8") as f:
            linhas = {r["r2_key"]: r for r in csv.DictReader(f)}

    for item in plano:
        anterior = linhas.get(item["r2_key"], {})
        # Não apagar a data de upload original quando o objeto já existia
        if item.get("status") == "JA_EXISTE_IDENTICO" and anterior.get("data_upload"):
            item["data_upload"] = anterior["data_upload"]
        linhas[item["r2_key"]] = {c: item.get(c, "") for c in COLUNAS_MANIFESTO}

    buffer = io.StringIO()
    escritor = csv.DictWriter(buffer, fieldnames=COLUNAS_MANIFESTO)
    escritor.writeheader()
    escritor.writerows(sorted(linhas.values(), key=lambda r: r["r2_key"]))
    conteudo = buffer.getvalue()

    MANIFESTO_LOCAL.write_text(conteudo, encoding="utf-8")
    s3.put_object(Bucket=BUCKET, Key=MANIFESTO_R2, Body=conteudo.encode("utf-8"),
                  ContentType="text/csv; charset=utf-8")
    print(f"\nManifesto salvo em: {MANIFESTO_LOCAL}  e  r2://{BUCKET}/{MANIFESTO_R2}")


# -----------------------------------------------------------------------------
# Execução
# -----------------------------------------------------------------------------
assert RAIZ.exists(), f"Pasta não encontrada: {RAIZ}"
plano, ignorados = montar_plano()

total = sum(i["bytes"] for i in plano)
usado = uso_atual_bucket()
print(f"Bucket: {BUCKET} | já ocupado: {usado / 1e9:.2f} GB")
print(f"Selecionados: {len(plano)} arquivos | {total / 1e9:.2f} GB "
      f"(estimativa após upload: {(usado + total) / 1e9:.2f} GB de {LIMITE_R2_GB} GB)\n")

for i in plano:
    print(f"  {i['bytes'] / 1e6:9.1f} MB  {i['r2_key']}")
print()
for linha in ignorados:
    print("  " + linha)

if (usado + total) / 1e9 > LIMITE_R2_GB * 0.9:
    print("\nATENÇÃO: o upload passaria de 90% do limite do R2. Revise o escopo antes de enviar.")

if DRY_RUN:
    print("\nDRY_RUN = True -> nada foi enviado. Revise a lista e rode de novo com DRY_RUN = False.")
else:
    for n, item in enumerate(plano, 1):
        try:
            enviar(item)
        except Exception as e:
            item["status"] = f"ERRO: {type(e).__name__}: {e}"
        print(f"[{n:>3}/{len(plano)}] {item['status']:<26} {item['r2_key']}")

    salvar_manifesto(plano)
    print("\nResumo:", dict(Counter(i["status"].split(":")[0] for i in plano)))
