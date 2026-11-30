"""Os .sql de sql/ precisam ser válidos e a v_indice precisa seguir as decisões 19 e 20."""
import random
from pathlib import Path

import duckdb
import pytest

PASTA_SQL = Path(__file__).resolve().parents[1] / "sql"
ARQUIVOS = sorted(PASTA_SQL.glob("*.sql"))
VIEWS = {
    "01_limpeza.sql": {"v_interrupcoes", "v_ocorrencias", "v_defesa_civil", "v_inmet_cidade"},
    "02_rateio.sql": {"v_interrupcoes_distrito", "v_ocorrencias_distrito"},
    "03_dia.sql": {"v_dia"},
    "04_distrito.sql": {"v_distrito_ano", "v_distrito_resumo"},
    "05_indice.sql": {"v_indice"},
}


def test_arquivos_esperados():
    assert [a.name for a in ARQUIVOS] == sorted(VIEWS)


@pytest.mark.parametrize("arq", ARQUIVOS, ids=lambda a: a.name)
def test_sql_cria_as_views(arq):
    stmts = duckdb.extract_statements(arq.read_text(encoding="utf-8"))
    assert stmts
    texto = " ".join(s.query.upper() for s in stmts)
    for v in VIEWS[arq.name]:
        assert f"CREATE OR REPLACE VIEW {v.upper()} AS" in texto


COLS = ["cd_distrito", "nm_distrito", "nm_regiao_05", "nm_subprefeitura", "lon", "lat", "n_consumidores",
        "horas_evento_ano", "horas_ano", "preparo_medio_evento_min", "exposicao_quedas", "quedas_100km_aereo_ano",
        "pct_rede_aerea", "pct_pop_ipvs_alta", "pct_domicilios_favela", "geojson"]


def indice(linhas):
    """Roda sql/05_indice.sql sobre uma v_distrito_resumo de teste."""
    con = duckdb.connect()
    tipos = ["INT", "VARCHAR", "VARCHAR", "VARCHAR"] + ["DOUBLE"] * 11 + ["VARCHAR"]
    con.execute(f"CREATE TABLE v_distrito_resumo ({', '.join(f'{c} {t}' for c, t in zip(COLS, tipos))})")
    con.executemany(f"INSERT INTO v_distrito_resumo VALUES ({', '.join('?' * len(COLS))})", linhas)
    for s in duckdb.extract_statements((PASTA_SQL / "05_indice.sql").read_text(encoding="utf-8")):
        con.execute(s)
    cur = con.execute("SELECT * FROM v_indice ORDER BY cd_distrito")
    nomes = [d[0] for d in cur.description]
    return [dict(zip(nomes, r)) for r in cur.fetchall()]


def distritos(n=96, semente=1):
    rnd = random.Random(semente)
    return [[i, f"D{i}", "Sul", "S", 0.0, 0.0, 1000.0, rnd.uniform(0, 20), rnd.uniform(0, 40), rnd.uniform(300, 1500),
             rnd.uniform(0, 50), 0.0, 0.9, rnd.uniform(0, 0.5), rnd.uniform(0, 0.3), "{}"] for i in range(1, n + 1)]


def test_indice_basico():
    r = indice(distritos())
    assert len(r) == 96
    assert all(0 <= x["indice"] <= 1 for x in r)
    assert sorted({x["classe"] for x in r}) == [1, 2, 3, 4, 5]
    assert {x["periodo"] for x in r} == {"2018-2025"}
    assert all(x["indice"] == x["indice_25"] and x["posicao"] == x["posicao_25"] for x in r)
    pior = min(r, key=lambda x: x["posicao"])
    assert pior["indice"] == max(x["indice"] for x in r) and pior["classe"] == 5


def test_pesos_iguais():
    for x in indice(distritos()):
        assert x["indice_25"] == pytest.approx((x["p_impacto"] + x["p_resposta"] + x["p_exposicao"] + x["p_social"]) / 4)
        assert x["indice_40"] == pytest.approx(0.4 * x["p_impacto"] + 0.2 * (x["p_resposta"] + x["p_exposicao"] + x["p_social"]))


def test_componente_sem_valor_fica_neutro():
    linhas = distritos()
    linhas[0][9] = None   # preparo_medio_evento_min
    r = indice(linhas)
    assert r[0]["p_resposta"] == 0.5


def test_exposicao_zero_fica_no_fim():
    linhas = distritos()
    linhas[0][10] = 0.0   # distrito sem rede aérea (exposição 0, decisão 20)
    r = indice(linhas)
    assert r[0]["p_exposicao"] == 0.0


def test_ranking_nao_depende_de_ruido_de_ponto_flutuante():
    """Valores que só diferem por erro de soma (~1e-14) precisam empatar na posição percentil."""
    base = distritos()
    for linha in base[:10]:
        linha[7] = 5.0
    com_ruido = [list(x) for x in base]
    for k, linha in enumerate(com_ruido[:10]):
        linha[7] = 5.0 + (k % 3) * 1e-14
    a, b = indice(base), indice(com_ruido)
    assert [x["posicao"] for x in a] == [x["posicao"] for x in b]
    assert [x["p_impacto"] for x in a] == [x["p_impacto"] for x in b]
