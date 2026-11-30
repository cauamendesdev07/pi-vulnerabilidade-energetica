"""Conexão com o pi6.duckdb e utilitários de consulta usados pelos scripts de análise."""
import duckdb
import polars as pl

from pi6.config import BANCO, SAIDA


def abrir_banco(somente_leitura: bool = True):
    """Abre o pi6.duckdb apontando as views para a pasta PI6_processado."""
    assert BANCO.exists(), f"Banco não encontrado: {BANCO} (rode pi6.database.montar_banco antes)"
    con = duckdb.connect(str(BANCO), read_only=somente_leitura)
    con.execute(f"SET file_search_path = '{SAIDA}'")
    return con


def tabela(con, sql) -> pl.DataFrame:
    """Resultado como DataFrame do Polars, sem depender da versão do DuckDB."""
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    return pl.DataFrame(cur.fetchall(), schema=cols, orient="row", infer_schema_length=None)


def mostrar(con, titulo, sql):
    print(f"\n{titulo}")
    print(tabela(con, sql))


def valor(con, sql):
    return con.execute(sql).fetchall()[0][0]
