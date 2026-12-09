"""Monta o banco pi6.duckdb a partir dos parquets tratados (ETLs 01 a 08).

O pi6.duckdb NÃO guarda dados (decisão 16): só views que leem os parquets por caminho RELATIVO
à pasta PI6_processado, as views de sql/ (limpeza, rateio, dia, distrito, índice) e a tabela _carga.
Quem abre o banco informa onde a pasta está:  SET file_search_path = '<pasta PI6_processado>'

Grava:
    PI6_processado/Infraestrutura-Cidade/GEOSAMPA/distritos_geojson.parquet  (contorno para os mapas)
    PI6_processado/pi6.duckdb  (a versão anterior vira pi6_anterior.duckdb)
    PI6_processado/_controle/manifesto_processados.csv  (SHA-256 e linhas de cada parquet)
    PI6_processado/_controle/banco_relatorio.txt

Monta no disco local, confere e só então copia para a pasta de destino. Se algo falhar, nada muda lá.
Executar:  python -m pi6.database.montar_banco
"""
import csv
import hashlib
import json
import shutil
import tempfile
import time
from pathlib import Path

import duckdb
import geopandas as gpd
import polars as pl
import pyarrow.parquet as pq
from shapely.geometry import mapping

from pi6.config import BANCO, CONTROLE, SAIDA
from pi6.database.conexao import tabela, valor
from pi6.relatorio import relatorio

pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(14)
pl.Config.set_tbl_width_chars(200)
pl.Config.set_fmt_str_lengths(50)

PASTA_SQL = Path(__file__).resolve().parents[3] / "sql"
BANCO_ANTERIOR = SAIDA / "pi6_anterior.duckdb"
# Formato do arquivo legível desde o DuckDB 1.0, qualquer que seja a versão que monta. Sem isso, um banco
# montado com DuckDB 2.x (o que o pip instala hoje fora do Colab) não abre no Superset, que usa o 1.3.2.
COMPATIBILIDADE = "v1.0.0"
MANIFESTO = CONTROLE / "manifesto_processados.csv"
GEOJSON = "Infraestrutura-Cidade/GEOSAMPA/distritos_geojson.parquet"

# view base no banco -> parquet (caminho relativo a PI6_processado)
TABELAS = {
    "distritos":            "Infraestrutura-Cidade/GEOSAMPA/distritos.parquet",
    "distrito_social":      "Infraestrutura-Cidade/GEOSAMPA/distrito_social.parquet",
    "subprefeituras":       "Infraestrutura-Cidade/GEOSAMPA/subprefeituras.parquet",
    "setores_censitarios":  "Infraestrutura-Cidade/GEOSAMPA/setores_censitarios.parquet",
    "defesa_civil":         "Infraestrutura-Cidade/GEOSAMPA/ocorrencias_defesa_civil.parquet",
    "conjuntos_enelsp":     "Energia/ANEEL/conjuntos_enelsp.parquet",
    "conjunto_distrito":    "Energia/ANEEL/conjunto_distrito.parquet",
    "alimentador_distrito": "Energia/ANEEL/alimentador_distrito.parquet",
    "rede_distrito":        "Energia/ANEEL/rede_distrito.parquet",
    "interrupcoes":         "Energia/ANEEL/interrupcoes_enelsp_sp.parquet",
    "ocorrencias":          "Energia/ANEEL/ocorrencias_enelsp_sp.parquet",
    "ocorrencias_diaria":   "Energia/ANEEL/ocorrencias_diaria_sp.parquet",
    "dec_fec":              "Energia/ANEEL/dec_fec_enelsp.parquet",
    "inmet_horario":        "Clima/INMET/inmet_horario_sp.parquet",
    "inmet_diario":         "Clima/INMET/inmet_diario_sp.parquet",
    "ouvidoria":            "Reclamacao-Percepcao/ANEEL/ouvidoria_enelsp_sp.parquet",
    "ouvidoria_diaria":     "Reclamacao-Percepcao/ANEEL/ouvidoria_diaria_sp.parquet",
}


def gerar_geojson_distritos():
    """Contorno dos distritos em lon/lat, simplificado (~10 m), como texto GeoJSON (mapas do Superset)."""
    g = gpd.read_parquet(SAIDA / TABELAS["distritos"], columns=["cd_distrito", "nm_distrito", "geometry"]).to_crs(4326)
    g["geometry"] = g.geometry.simplify(0.0001, preserve_topology=True)
    g["geojson"] = [json.dumps(mapping(x), separators=(",", ":")) for x in g.geometry]
    g.drop(columns="geometry").to_parquet(SAIDA / GEOJSON, index=False)
    print(f"{GEOJSON}: {len(g)} distritos")


def sha256(caminho):
    h = hashlib.sha256()
    with open(caminho, "rb") as f:
        for bloco in iter(lambda: f.read(8 * 1024**2), b""):
            h.update(bloco)
    return h.hexdigest()


def gravar_manifesto():
    """SHA-256 e linhas de cada parquet. Comparar com o manifesto anterior mostra o que mudou."""
    antigo = {}
    if MANIFESTO.exists():
        with open(MANIFESTO, encoding="utf-8") as f:
            antigo = {(r.get("arquivo") or r.get("arquivo_local")): r.get("sha256") for r in csv.DictReader(f)}
    linhas = []
    for arq in sorted(p for p in SAIDA.rglob("*.parquet") if "_controle" not in p.parts):
        rel = arq.relative_to(SAIDA).as_posix()
        h = sha256(arq)
        meta = pq.read_metadata(arq)
        linhas.append({"arquivo": rel, "bytes": arq.stat().st_size, "linhas": meta.num_rows,
                       "colunas": meta.num_columns, "sha256": h,
                       "situacao": "novo" if rel not in antigo else ("igual" if antigo[rel] == h else "mudou")})
    MANIFESTO.parent.mkdir(parents=True, exist_ok=True)
    with open(MANIFESTO, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(linhas[0]))
        w.writeheader()
        w.writerows(linhas)
    df = pl.DataFrame(linhas)
    print(f"\nManifesto: {len(linhas)} parquets, {df['bytes'].sum() / 1e6:.1f} MB no total")
    print(df.group_by("situacao").agg(pl.len().alias("arquivos")).sort("situacao"))
    mudou = df.filter(pl.col("situacao") != "igual")["arquivo"].to_list()
    if antigo and mudou:
        print("Baixar de novo para a máquina:", mudou)
    return {r["arquivo"]: r for r in linhas}


def criar_views_base(con, man):
    con.execute(f"SET file_search_path = '{SAIDA}'")         # só nesta sessão; não fica no arquivo
    resumo = []
    for nome, rel in TABELAS.items():
        assert rel in man, f"Parquet não encontrado: {rel} (rodou o ETL correspondente?)"
        cols = tabela(con, f"DESCRIBE SELECT * FROM read_parquet('{rel}')")["column_name"].to_list()
        tira = " EXCLUDE (geometry)" if "geometry" in cols else ""
        if nome == "distritos":
            sql = (f"SELECT d.*{tira}, g.geojson FROM read_parquet('{rel}') d "
                   f"LEFT JOIN read_parquet('{GEOJSON}') g USING (cd_distrito)")
        else:
            sql = f"SELECT *{tira} FROM read_parquet('{rel}')"
        con.execute(f"CREATE VIEW {nome} AS {sql}")
        resumo.append({"view": nome, "linhas_lidas": valor(con, f"SELECT count(*) FROM {nome}"),
                       "linhas_parquet": int(man[rel]["linhas"]), "sha256": man[rel]["sha256"],
                       "geometria_retirada": bool(tira), "arquivo": rel})
    df = pl.DataFrame(resumo).with_columns(pl.lit(time.strftime("%Y-%m-%d %H:%M")).alias("montado_em"))
    con.register("resumo_df", df.to_arrow())
    con.execute("CREATE TABLE _carga AS SELECT * FROM resumo_df")
    con.unregister("resumo_df")
    print("\nViews base (caminho relativo a PI6_processado):")
    print(df.drop("sha256", "montado_em"))
    erradas = df.filter(pl.col("linhas_lidas") != pl.col("linhas_parquet"))
    assert erradas.is_empty(), f"Linhas lidas diferentes do parquet: {erradas['view'].to_list()}"
    sem = valor(con, "SELECT count(*) FROM distritos WHERE geojson IS NULL")
    assert sem == 0, f"{sem} distritos sem geojson"


def criar_views_sql(con):
    """Executa sql/*.sql em ordem (01_limpeza, 02_rateio, 03_dia, 04_distrito, 05_indice)."""
    arquivos = sorted(PASTA_SQL.glob("*.sql"))
    assert arquivos, f"Nenhum .sql em {PASTA_SQL}"
    print("\nViews de sql/:")
    for arq in arquivos:
        for stmt in duckdb.extract_statements(arq.read_text(encoding="utf-8")):
            con.execute(stmt)
        print(f"  {arq.name}")
    nomes = [r[0] for r in con.execute(
        "SELECT view_name FROM duckdb_views() WHERE NOT internal AND view_name LIKE 'v\\_%' ESCAPE '\\' "
        "ORDER BY view_name").fetchall()]
    print(pl.DataFrame([{"view": n, "linhas": valor(con, f"SELECT count(*) FROM {n}")} for n in nomes]))
    n = valor(con, "SELECT count(*) FROM v_indice")
    assert n == 96, f"v_indice com {n} distritos (esperado 96)"


def main():
    local = Path(tempfile.gettempdir()) / "pi6_build.duckdb"
    print(f"duckdb {duckdb.__version__} | montagem em {local} | destino {BANCO}\n")
    local.unlink(missing_ok=True)
    gerar_geojson_distritos()
    man = gravar_manifesto()
    con = duckdb.connect(str(local), config={"storage_compatibility_version": COMPATIBILIDADE})
    criar_views_base(con, man)
    criar_views_sql(con)
    con.execute("CHECKPOINT")
    con.close()

    # cópia para o destino só depois de tudo acima ter passado
    tmp = SAIDA / "pi6_novo.duckdb"
    shutil.copy2(local, tmp)
    teste = duckdb.connect(str(tmp), read_only=True)            # abre a cópia como a máquina vai abrir
    teste.execute(f"SET file_search_path = '{SAIDA}'")
    n = teste.execute("SELECT count(*) FROM _carga").fetchall()[0][0]
    d = teste.execute("SELECT count(*) FROM v_indice").fetchall()[0][0]
    teste.close()
    assert n == len(TABELAS) and d == 96, "Cópia do banco não abriu corretamente"
    if BANCO.exists():
        BANCO.replace(BANCO_ANTERIOR)
        print(f"\nVersão anterior guardada em {BANCO_ANTERIOR.name}")
    tmp.replace(BANCO)
    print(f"Banco gravado: {BANCO} ({BANCO.stat().st_size / 1e6:.1f} MB)")
    print(f"Versão do DuckDB usada: {duckdb.__version__} (arquivo no formato {COMPATIBILIDADE}: abre no DuckDB 1.0 ou mais novo)")
    print("Para consultar em outro lugar: abrir o pi6.duckdb e rodar  SET file_search_path = '<pasta PI6_processado>'")


if __name__ == "__main__":
    with relatorio(CONTROLE / "banco_relatorio.txt", exigir_raiz=False):
        main()
